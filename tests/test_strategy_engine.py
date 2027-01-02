import http.client
import os
from dataclasses import replace
from decimal import Decimal
from unittest import TestCase
from unittest.mock import patch

from okx_quant.engine import (
    CancelActiveOrderResult,
    OKX_DYNAMIC_STOP_MONITOR_MAX_READ_FAILURES,
    get_okx_read_retry_config,
    OrderSizeTooSmallError,
    FilledPosition,
    ManagedEntryOrder,
    StartupSignalGateState,
    StrategyEngine,
    _advance_dynamic_stop_live,
    _format_size_with_contract_equivalent,
    _infer_dynamic_next_trigger_r_from_stop,
    _idle_signal_wait_seconds,
    _is_exchange_dynamic_stop_candidate_valid,
    _should_skip_startup_signal,
    build_order_plan,
    can_use_exchange_managed_orders,
    determine_order_size,
    fixed_entry_side_mode_support_reason,
    supports_fixed_entry_side_mode,
    validate_entry_side_mode_support,
)
from okx_quant.engine_strategy_router import EngineStrategyRouter
from okx_quant.models import Candle, Credentials, Instrument, OrderPlan, SignalDecision, StrategyConfig
from okx_quant.okx_client import (
    OkxApiError,
    OkxOrderResult,
    OkxOrderStatus,
    OkxPosition,
    OkxPositionHistoryItem,
    OkxTradeOrderItem,
)
from okx_quant.strategies.ema_atr import EmaAtrStrategy
from okx_quant.strategy_catalog import (
    STRATEGY_EMA_BREAKOUT_LONG_ID,
    STRATEGY_DYNAMIC_ID,
    STRATEGY_DYNAMIC_LONG_ID,
    STRATEGY_DYNAMIC_MTF_LONG_ID,
    STRATEGY_DYNAMIC_SHORT_ID,
    STRATEGY_EMA5_EMA8_ID,
    STRATEGY_EMA55_SLOPE_SHORT_ID,
    STRATEGY_SAR_EF_ID,
)


class _HistoryClient:
    @staticmethod
    def get_positions_history(credentials, *, environment: str, inst_types: tuple[str, ...], limit: int):  # noqa: ANN001,ARG004
        return []


class StrategyEngineTest(TestCase):
    def test_evaluate_live_market_gate_is_independent_from_daily_filter(self) -> None:
        engine = StrategyEngine(object(), lambda _message: None)
        config = StrategyConfig(
            inst_id="SOL-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="live",
            tp_sl_trigger_type="mark",
            runtime_gate_enabled=True,
            runtime_gate_bar="4H",
            runtime_gate_ma_type="ema",
            runtime_gate_period=2,
        )
        rising = [
            Candle(1, Decimal("1"), Decimal("1"), Decimal("1"), Decimal("1"), Decimal("1"), True),
            Candle(2, Decimal("2"), Decimal("2"), Decimal("2"), Decimal("2"), Decimal("2"), True),
        ]
        with patch.object(engine, "_get_candles_with_retry", return_value=rising):
            allowed, note = engine.evaluate_live_market_gate(Credentials("k", "s", "p"), config)
        self.assertTrue(allowed)
        self.assertIn("独立行情运行条件", note)

        flat = [
            Candle(1, Decimal("1"), Decimal("1"), Decimal("1"), Decimal("1"), Decimal("1"), True),
            Candle(2, Decimal("1"), Decimal("1"), Decimal("1"), Decimal("1"), Decimal("1"), True),
        ]
        with patch.object(engine, "_get_candles_with_retry", return_value=flat):
            allowed, note = engine.evaluate_live_market_gate(Credentials("k", "s", "p"), config)
        self.assertTrue(allowed)
        self.assertIn("当前偏置=neutral", note)

    def test_build_okx_write_failure_message_explains_environment_mismatch(self) -> None:
        message = StrategyEngine._build_okx_write_failure_message(
            label="开仓报单",
            inst_id="DOGE-USDT-SWAP",
            cl_ord_id="abc123",
            detail='HTTP 401: {"msg":"APIKey does not match current environment.","code":"50101"}',
            code="50101",
        )

        self.assertIn("API Key 与当前交易环境不匹配", message)
        self.assertIn("demo 还是 live", message)

    def test_log_strategy_start_uses_actual_moving_average_labels(self) -> None:
        messages: list[str] = []
        engine = StrategyEngine(object(), messages.append)
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_type="ma",
            ema_period=21,
            trend_ema_type="ema",
            trend_ema_period=55,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            entry_reference_ema_period=0,
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
        )

        engine._log_strategy_start(config, instrument, instrument)

        self.assertEqual(len(messages), 1)
        self.assertIn("快线均线=MA21", messages[0])
        self.assertIn("趋势均线=EMA55", messages[0])
        self.assertIn("挂单参考线=跟随快线(MA21)", messages[0])

    def test_log_strategy_start_includes_daily_filter_summary(self) -> None:
        messages: list[str] = []
        engine = StrategyEngine(object(), messages.append)
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            entry_reference_ema_period=0,
            daily_filter_enabled=True,
            daily_filter_boundary="bjt_08",
            daily_filter_mode="close_vs_ma",
            daily_filter_scope="long_only",
            daily_filter_ma_type="ma",
            daily_filter_period=5,
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
        )

        engine._log_strategy_start(config, instrument, instrument)

        self.assertEqual(len(messages), 1)
        self.assertIn("日线过滤", messages[0])
        self.assertIn("北京时间8点", messages[0])

    def test_sar_filter_summary_distinguishes_ema_and_higher_timeframe(self) -> None:
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP", bar="1H", ema_period=50, atr_period=20,
            atr_stop_multiplier=Decimal("3"), atr_take_multiplier=Decimal("0"),
            order_size=Decimal("1"), trade_mode="cross", signal_mode="both",
            position_mode="net", environment="demo", tp_sl_trigger_type="mark",
            strategy_id="sar_ef", sar_version="E",
        )
        self.assertIn("EMA50均线方向", config.strategy_filter_summary())
        higher_config = replace(config, sar_version="F", mtf_filter_bar="4H")
        self.assertIn("1H→4H", higher_config.strategy_filter_summary())

    def test_ema55_slope_same_bar_reentry_block_defaults_enabled(self) -> None:
        field = StrategyConfig.__dataclass_fields__["ema55_slope_same_bar_reentry_block"]

        self.assertTrue(field.default)

    def test_trade_settlement_waiter_releases_gate_only_after_completion(self) -> None:
        messages: list[str] = []
        calls: list[object] = []

        def _waiter(stop_event) -> bool:  # noqa: ANN001
            calls.append(stop_event)
            return True

        engine = StrategyEngine(
            _HistoryClient(),
            messages.append,
            trade_settlement_waiter=_waiter,
        )

        self.assertTrue(engine._wait_for_trade_settlement())
        self.assertEqual(calls, [engine._stop_event])
        self.assertEqual(messages, ["本轮结算完成，开仓门禁已释放。"])

    def test_ema55_slope_short_local_strategy_continues_after_round_trip(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        monitor_calls: list[bool] = []
        candles = self._make_candles([str(100 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False
                self._wait_calls = 0

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._wait_calls += 1
                if self._wait_calls >= 1:
                    self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            _HistoryClient(),
            messages.append,
            strategy_name="均线斜率做空",
            session_id="S-slope-loop",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_local_mode_summary = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._clear_ema55_slope_same_bar_reentry_block_if_advanced = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_ema55_slope_same_bar_reentry_block_ts = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._apply_live_daily_filter_to_decision = lambda _candles, _config, decision: decision  # type: ignore[assignment]
        engine._build_local_protection_plan = lambda *args, **kwargs: object()  # type: ignore[assignment]
        engine._open_local_position = lambda *args, **kwargs: FilledPosition(  # type: ignore[assignment]
            ord_id="ord-1",
            cl_ord_id="cl-1",
            inst_id="DOGE-USDT-SWAP",
            side="sell",
            close_side="buy",
            pos_side=None,
            size=Decimal("4"),
            entry_price=Decimal("0.08504"),
            entry_ts=0,
        )
        engine._monitor_ema55_slope_short_local_exit = (  # type: ignore[assignment]
            lambda *args, **kwargs: monitor_calls.append(True)
        )

        config = StrategyConfig(
            inst_id="DOGE-USDT-SWAP",
            trade_inst_id="DOGE-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            atr_period=13,
            atr_stop_multiplier=Decimal("1"),
            atr_take_multiplier=Decimal("2"),
            order_size=Decimal("4"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
            poll_seconds=10,
        )
        instrument = Instrument(
            inst_id="DOGE-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.00001"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
        )

        def _fake_evaluate(_candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="short",
                reason="MA21 斜率达到阈值",
                candle_ts=_candles[-1].ts,
                entry_reference=Decimal("0.08504"),
                atr_value=Decimal("0.001"),
                ema_value=Decimal("0.085"),
                signal_candle_high=Decimal("0.086"),
                signal_candle_low=Decimal("0.084"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.evaluate_ema55_slope_short_signal",
            new=_fake_evaluate,
        ):
            engine._run_ema55_slope_short_local_strategy(None, config, instrument, instrument)  # type: ignore[arg-type]

        self.assertEqual(monitor_calls, [True])
        self.assertTrue(any("本轮持仓已结束，继续监控下一次信号。" in message for message in messages))
        self.assertEqual(waits, [10])

    def test_wait_for_order_fill_recovers_long_short_pos_side_from_account_mode(self) -> None:
        class _Client:
            @staticmethod
            def _get_account_config_cached(credentials, config):  # noqa: ANN001,ARG004
                return type("Cfg", (), {"position_mode": "long_short_mode"})()

        engine = StrategyEngine(_Client(), lambda _message: None)
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-short-1",
            state="filled",
            side="sell",
            ord_type="market",
            price=Decimal("71.84"),
            avg_price=Decimal("71.84"),
            size=Decimal("4.05"),
            filled_size=Decimal("4.05"),
            raw={},
        )
        instrument = Instrument(
            inst_id="SOL-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="SOL-USDT-SWAP",
            trade_inst_id="SOL-USDT-SWAP",
            bar="1H",
            ema_period=20,
            trend_ema_period=55,
            atr_period=15,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
        )

        filled = engine._wait_for_order_fill(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            trade_instrument=instrument,
            side="sell",
            pos_side=None,
            result=OkxOrderResult(
                ord_id="ord-short-1",
                cl_ord_id="cl-short-1",
                s_code="0",
                s_msg="accepted",
                raw={},
            ),
            estimated_entry=Decimal("71.84"),
        )

        self.assertEqual(filled.pos_side, "short")
        self.assertEqual(filled.close_side, "buy")

    def test_find_managed_position_recovers_expected_side_from_account_mode(self) -> None:
        class _Client:
            @staticmethod
            def _get_account_config_cached(credentials, config):  # noqa: ANN001,ARG004
                return type("Cfg", (), {"position_mode": "long_short_mode"})()

        engine = StrategyEngine(_Client(), lambda _message: None)
        engine._get_positions_with_retry = lambda *args, **kwargs: [  # type: ignore[assignment]
            OkxPosition(
                inst_id="ETH-USDT-SWAP",
                inst_type="SWAP",
                pos_side="long",
                mgn_mode="cross",
                position=Decimal("0.02"),
                avail_position=Decimal("0.02"),
                avg_price=Decimal("2300"),
                mark_price=Decimal("2301"),
                unrealized_pnl=None,
                unrealized_pnl_ratio=None,
                liquidation_price=None,
                leverage=None,
                margin_ccy=None,
                last_price=None,
                realized_pnl=None,
                margin_ratio=None,
                initial_margin=None,
                maintenance_margin=None,
                delta=None,
                gamma=None,
                vega=None,
                theta=None,
                raw={},
            )
        ]
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            trade_inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
        )
        position = FilledPosition(
            ord_id="ord-1",
            cl_ord_id="cl-1",
            inst_id="ETH-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side=None,
            size=Decimal("0.02"),
            entry_price=Decimal("2300"),
            entry_ts=0,
        )

        matched = engine._find_managed_position(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            instrument,
            position,
        )

        self.assertIsNotNone(matched)
        self.assertEqual(matched.pos_side, "long")

    def test_find_managed_position_ignores_opposite_side_in_long_short_mode(self) -> None:
        class _Client:
            @staticmethod
            def _get_account_config_cached(credentials, config):  # noqa: ANN001,ARG004
                return type("Cfg", (), {"position_mode": "long_short_mode"})()

        engine = StrategyEngine(_Client(), lambda _message: None)
        engine._get_positions_with_retry = lambda *args, **kwargs: [  # type: ignore[assignment]
            OkxPosition(
                inst_id="ETH-USDT-SWAP",
                inst_type="SWAP",
                pos_side="short",
                mgn_mode="cross",
                position=Decimal("0.02"),
                avail_position=Decimal("0.02"),
                avg_price=Decimal("2300"),
                mark_price=Decimal("2301"),
                unrealized_pnl=None,
                unrealized_pnl_ratio=None,
                liquidation_price=None,
                leverage=None,
                margin_ccy=None,
                last_price=None,
                realized_pnl=None,
                margin_ratio=None,
                initial_margin=None,
                maintenance_margin=None,
                delta=None,
                gamma=None,
                vega=None,
                theta=None,
                raw={},
            )
        ]
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            trade_inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
        )
        position = FilledPosition(
            ord_id="ord-1",
            cl_ord_id="cl-1",
            inst_id="ETH-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side=None,
            size=Decimal("0.02"),
            entry_price=Decimal("2300"),
            entry_ts=0,
        )

        matched = engine._find_managed_position(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            instrument,
            position,
        )

        self.assertIsNone(matched)

    def test_close_position_resolves_exit_pos_side_from_account_mode(self) -> None:
        captured_exit: dict[str, object] = {}

        class _Client:
            @staticmethod
            def _get_account_config_cached(credentials, config):  # noqa: ANN001,ARG004
                return type("Cfg", (), {"position_mode": "long_short_mode"})()

        engine = StrategyEngine(_Client(), lambda _message: None)
        engine._place_exit_order = lambda credentials, config, **kwargs: captured_exit.update(kwargs) or OkxOrderResult(  # type: ignore[assignment]
            ord_id="ord-exit-1",
            cl_ord_id="cl-exit-1",
            s_code="0",
            s_msg="accepted",
            raw={},
        )
        engine._wait_for_order_fill = lambda *args, **kwargs: FilledPosition(  # type: ignore[assignment]
            ord_id="ord-exit-1",
            cl_ord_id="cl-exit-1",
            inst_id="SOL-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side="short",
            size=Decimal("4.05"),
            entry_price=Decimal("69.56"),
            entry_ts=0,
        )
        engine._lookup_recent_position_close_history = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._position_history_total_net_pnl_text = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._notify_trade_close = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._estimate_trade_entry_price_with_retry = lambda *args, **kwargs: Decimal("69.56")  # type: ignore[assignment]
        instrument = Instrument(
            inst_id="SOL-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="SOL-USDT-SWAP",
            trade_inst_id="SOL-USDT-SWAP",
            bar="1H",
            ema_period=20,
            trend_ema_period=55,
            atr_period=15,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
        )
        position = FilledPosition(
            ord_id="ord-entry-1",
            cl_ord_id="cl-entry-1",
            inst_id="SOL-USDT-SWAP",
            side="sell",
            close_side="buy",
            pos_side=None,
            size=Decimal("4.05"),
            entry_price=Decimal("71.84"),
            entry_ts=0,
        )

        engine._close_position(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            instrument,
            position,
            "斜率转正",
        )

        self.assertEqual(captured_exit["pos_side"], "short")

    def test_match_recent_position_close_history_prefers_fresh_close_match(self) -> None:
        close_ms = 1_780_000_000_000
        position = FilledPosition(
            ord_id="ord-entry-1",
            cl_ord_id="cl-entry-1",
            inst_id="DOGE-USDT-SWAP",
            side="sell",
            close_side="buy",
            pos_side="short",
            size=Decimal("4.19"),
            entry_price=Decimal("0.07669"),
            entry_ts=close_ms - 23 * 60 * 60 * 1000,
        )
        stale_item = OkxPositionHistoryItem(
            update_time=close_ms - 21 * 60 * 60 * 1000,
            inst_id="DOGE-USDT-SWAP",
            inst_type="SWAP",
            mgn_mode="cross",
            pos_side="short",
            direction="net",
            open_avg_price=Decimal("0.07669"),
            close_avg_price=Decimal("0.07346"),
            close_size=Decimal("4.19"),
            pnl=Decimal("13.54"),
            realized_pnl=Decimal("13.32"),
            settle_pnl=Decimal("0"),
            raw={},
            fee=Decimal("-0.37"),
            funding_fee=Decimal("0.04"),
        )
        fresh_item = OkxPositionHistoryItem(
            update_time=close_ms + 30_000,
            inst_id="DOGE-USDT-SWAP",
            inst_type="SWAP",
            mgn_mode="cross",
            pos_side="short",
            direction="net",
            open_avg_price=Decimal("0.07669"),
            close_avg_price=Decimal("0.07609"),
            close_size=Decimal("4.19"),
            pnl=Decimal("2.51"),
            realized_pnl=Decimal("2.28"),
            settle_pnl=Decimal("0"),
            raw={},
            fee=Decimal("-0.25"),
            funding_fee=Decimal("0.02"),
        )

        matched = StrategyEngine._match_recent_position_close_history(
            [stale_item, fresh_item],
            position=position,
            exit_price=Decimal("0.07609"),
            close_ms=close_ms,
        )

        self.assertIs(matched, fresh_item)

    def test_close_position_ignores_stale_history_pnl_when_recent_close_history_is_missing(self) -> None:
        captured_close: dict[str, object] = {}
        close_ms = 1_780_000_000_000
        stale_item = OkxPositionHistoryItem(
            update_time=close_ms - 21 * 60 * 60 * 1000,
            inst_id="DOGE-USDT-SWAP",
            inst_type="SWAP",
            mgn_mode="cross",
            pos_side="short",
            direction="net",
            open_avg_price=Decimal("0.07669"),
            close_avg_price=Decimal("0.07346"),
            close_size=Decimal("4.19"),
            pnl=Decimal("13.54"),
            realized_pnl=Decimal("13.32"),
            settle_pnl=Decimal("0"),
            raw={},
            fee=Decimal("-0.37"),
            funding_fee=Decimal("0.04"),
        )

        engine = StrategyEngine(object(), lambda _message: None)
        engine._place_exit_order = lambda credentials, config, **kwargs: OkxOrderResult(  # type: ignore[assignment]
            ord_id="ord-exit-1",
            cl_ord_id="cl-exit-1",
            s_code="0",
            s_msg="accepted",
            raw={},
        )
        engine._wait_for_order_fill = lambda *args, **kwargs: FilledPosition(  # type: ignore[assignment]
            ord_id="ord-exit-1",
            cl_ord_id="cl-exit-1",
            inst_id="DOGE-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side="short",
            size=Decimal("4.19"),
            entry_price=Decimal("0.07609"),
            entry_ts=close_ms,
            price_delta_multiplier=Decimal("1000"),
        )
        engine._get_positions_history_with_retry = lambda *args, **kwargs: [stale_item]  # type: ignore[assignment]
        engine._notify_trade_close = lambda *args, **kwargs: captured_close.update(kwargs)  # type: ignore[assignment]
        engine._estimate_trade_entry_price_with_retry = lambda *args, **kwargs: Decimal("0.07609")  # type: ignore[assignment]

        instrument = Instrument(
            inst_id="DOGE-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.00001"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
            settle_ccy="USDT",
            ct_val=Decimal("1000"),
            ct_mult=Decimal("1"),
            ct_val_ccy="DOGE",
        )
        config = StrategyConfig(
            inst_id="DOGE-USDT-SWAP",
            trade_inst_id="DOGE-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            atr_period=13,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
        )
        position = FilledPosition(
            ord_id="ord-entry-1",
            cl_ord_id="cl-entry-1",
            inst_id="DOGE-USDT-SWAP",
            side="sell",
            close_side="buy",
            pos_side="short",
            size=Decimal("4.19"),
            entry_price=Decimal("0.07669"),
            entry_ts=close_ms - 23 * 60 * 60 * 1000,
            price_delta_multiplier=Decimal("1000"),
        )

        engine._close_position(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            instrument,
            position,
            "斜率转正",
        )

        self.assertEqual(captured_close["trade_pnl"], "2.514")

    def test_get_okx_read_retry_config_env_overrides(self) -> None:
        with patch.dict(
            os.environ,
            {
                "QQOKX_READ_RETRY_ATTEMPTS": "12",
                "QQOKX_READ_RETRY_BASE_DELAY_SECONDS": "2",
                "QQOKX_READ_RETRY_MAX_DELAY_SECONDS": "15",
            },
            clear=False,
        ):
            attempts, base, max_delay = get_okx_read_retry_config()
        self.assertEqual(attempts, 12)
        self.assertEqual(base, 2.0)
        self.assertEqual(max_delay, 15.0)

    def test_get_okx_read_retry_config_clamps_max_delay_to_at_least_base(self) -> None:
        with patch.dict(
            os.environ,
            {
                "QQOKX_READ_RETRY_BASE_DELAY_SECONDS": "5",
                "QQOKX_READ_RETRY_MAX_DELAY_SECONDS": "2",
            },
            clear=False,
        ):
            _attempts, base, max_delay = get_okx_read_retry_config()
        self.assertEqual(base, 5.0)
        self.assertGreaterEqual(max_delay, base)

    def _make_candles(self, closes: list[str]) -> list[Candle]:
        candles: list[Candle] = []
        previous_close = Decimal(closes[0])
        for index, raw_close in enumerate(closes, start=1):
            close = Decimal(raw_close)
            open_price = previous_close
            high = max(open_price, close) + Decimal("1")
            low = min(open_price, close) - Decimal("1")
            candles.append(Candle(index, open_price, high, low, close, Decimal("1"), True))
            previous_close = close
        return candles

    def _run_dynamic_exchange_reentry_probe(
        self,
        *,
        candle_counts: list[int],
        stop_after_waits: int,
        max_entries_per_trend: int = 3,
        rejected_candle_ts: set[int] | None = None,
        no_signal_candle_ts: set[int] | None = None,
    ) -> tuple[list[int], list[int], int, list[float], list[str]]:
        messages: list[str] = []
        waits: list[float] = []
        attempted_candles: list[int] = []
        accepted_candles: list[int] = []
        evaluate_calls = 0
        candle_read_index = 0
        rejected = rejected_candle_ts or set()
        no_signal = no_signal_candle_ts or set()

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                if len(waits) >= stop_after_waits:
                    self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S-reentry-probe",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2305")  # type: ignore[assignment]
        engine._manage_filled_dynamic_entry = lambda *args, **kwargs: None  # type: ignore[assignment]

        def _candles(*_args, **_kwargs):  # noqa: ANN001
            nonlocal candle_read_index
            index = min(candle_read_index, len(candle_counts) - 1)
            candle_read_index += 1
            return self._make_candles([str(2000 + item) for item in range(candle_counts[index])])

        def _decision(confirmed, *_args, **_kwargs):  # noqa: ANN001
            nonlocal evaluate_calls
            evaluate_calls += 1
            if confirmed[-1].ts in no_signal:
                return SignalDecision(
                    signal=None,
                    reason="趋势失效",
                    candle_ts=confirmed[-1].ts,
                    entry_reference=None,
                    atr_value=Decimal("10"),
                    ema_value=Decimal("2290"),
                )
            return SignalDecision(
                signal="long",
                reason="趋势成立",
                candle_ts=confirmed[-1].ts,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
            )

        def _submit(*_args, plan: OrderPlan, **_kwargs):  # noqa: ANN001
            attempted_candles.append(plan.candle_ts)
            if plan.candle_ts in rejected:
                return None
            accepted_candles.append(plan.candle_ts)
            suffix = len(accepted_candles)
            return (
                f"cl-{suffix}",
                OkxOrderResult(
                    ord_id=f"ord-{suffix}",
                    cl_ord_id=f"cl-{suffix}",
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                ),
                f"slg-{suffix}",
            )

        engine._get_candles_with_retry = _candles  # type: ignore[assignment]
        engine._evaluate_dynamic_signal_decision = _decision  # type: ignore[assignment]
        engine._submit_dynamic_limit_entry_order = _submit  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-filled",
            state="filled",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=Decimal("2299"),
            size=Decimal("0.01"),
            filled_size=Decimal("0.01"),
            raw={},
        )

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            max_entries_per_trend=max_entries_per_trend,
            take_profit_mode="dynamic",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        with patch("okx_quant.engine.time.time", return_value=0.0):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        return attempted_candles, accepted_candles, evaluate_calls, waits, messages

    def test_dynamic_mtf_live_decision_loads_filter_candles_and_blocks_mismatch(self) -> None:
        requested: list[tuple[str, str, int]] = []
        filter_candles = self._make_candles(["110", "106", "103", "101", "100"])

        class _StubClient:
            def get_candles(self, inst_id: str, bar: str, limit: int = 200) -> list[Candle]:
                requested.append((inst_id, bar, limit))
                return filter_candles[-limit:]

        engine = StrategyEngine(_StubClient(), lambda _message: None)
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="15m",
            ema_period=2,
            trend_ema_period=3,
            big_ema_period=4,
            atr_period=2,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_MTF_LONG_ID,
            risk_amount=Decimal("100"),
            entry_reference_ema_period=0,
            mtf_filter_bar="1H",
            mtf_filter_fast_ema_period=2,
            mtf_filter_slow_ema_period=3,
        )

        decision = engine._evaluate_dynamic_signal_decision(
            self._make_candles(["100", "101", "103", "106", "110"]),
            config,
            effective_signal_mode="long_only",
            price_increment=Decimal("0.1"),
        )

        self.assertIsNone(decision.signal)
        self.assertIn("高周期过滤未放行", decision.reason)
        self.assertEqual(requested[0][0], "BTC-USDT-SWAP")
        self.assertEqual(requested[0][1], "1H")

    def test_apply_live_daily_filter_to_decision_blocks_disallowed_signal(self) -> None:
        engine = StrategyEngine(object(), lambda _message: None)
        engine._build_live_daily_direction_filter_bias = lambda entry_candles, config: ["short"] * len(entry_candles)  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="15m",
            ema_period=21,
            trend_ema_period=55,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            daily_filter_enabled=True,
            daily_filter_boundary="exchange",
            daily_filter_mode="close_vs_ma",
            daily_filter_scope="both",
            daily_filter_ma_type="ema",
            daily_filter_period=5,
        )
        candles = self._make_candles(["100", "101", "102"])
        decision = SignalDecision(
            signal="long",
            reason="base signal",
            candle_ts=candles[-1].ts,
            entry_reference=Decimal("102"),
            atr_value=Decimal("1"),
            ema_value=Decimal("101"),
        )

        filtered = engine._apply_live_daily_filter_to_decision(candles, config, decision)

        self.assertIsNone(filtered.signal)
        self.assertIn("日线过滤未放行", filtered.reason)

    def test_apply_live_daily_filter_fails_closed_when_daily_history_is_unavailable(self) -> None:
        engine = StrategyEngine(object(), lambda _message: None)

        def unavailable(_entry_candles, _config):
            raise TimeoutError("daily history unavailable")

        engine._build_live_daily_direction_filter_bias = unavailable  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
            daily_filter_enabled=True,
            daily_filter_boundary="bjt_00",
            daily_filter_mode="close_vs_ma",
            daily_filter_scope="both",
            daily_filter_ma_type="ma",
            daily_filter_period=50,
        )
        candles = self._make_candles(["100", "101", "102"])
        decision = SignalDecision(
            signal="short",
            reason="base short signal",
            candle_ts=candles[-1].ts,
            entry_reference=Decimal("102"),
            atr_value=Decimal("1"),
            ema_value=Decimal("101"),
        )

        filtered = engine._apply_live_daily_filter_to_decision(candles, config, decision)

        self.assertIsNone(filtered.signal)
        self.assertIn("日线过滤数据不可用", filtered.reason)
        self.assertIn("禁止新开仓", filtered.reason)

    def test_reapai_ma50_v2_loads_only_complete_consecutive_native_daily_bars(self) -> None:
        engine = StrategyEngine(object(), lambda _message: None)
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP", bar="1H", ema_period=21, trend_ema_period=55,
            atr_period=10, atr_stop_multiplier=Decimal("2"), atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"), trade_mode="cross", signal_mode="long_only",
            position_mode="net", environment="demo", tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID, daily_filter_enabled=True,
            daily_filter_boundary="bjt_00", daily_filter_mode="close_vs_ma",
            daily_filter_scope="both", daily_filter_ma_type="ma", daily_filter_period=50,
        )
        day_ms = 86_400_000
        hour_ms = 3_600_000
        base_ts = (1_700_000_000_000 // day_ms) * day_ms + 16 * hour_ms
        daily = [
            Candle(base_ts + i * day_ms, Decimal("100"), Decimal("101"), Decimal("99"),
                   Decimal(100 + i), Decimal("1"), True)
            for i in range(55)
        ]
        entry = [Candle(base_ts + 55 * day_ms - hour_ms, Decimal("100"), Decimal("101"),
                        Decimal("99"), Decimal("100"), Decimal("1"), True)]
        requested: list[tuple[str, int]] = []

        def get_candles(inst_id, bar, *, limit):
            requested.append((bar, limit))
            return daily

        engine._get_candles_with_retry = get_candles  # type: ignore[assignment]
        with patch("okx_quant.engine.time.time", return_value=(base_ts + 55 * day_ms) / 1000):
            loaded = engine._load_daily_filter_confirmed_candles(config, entry)

        self.assertEqual(len(loaded), 55)
        self.assertEqual(requested, [("1D", 55)])

        daily_with_gap = [c for i, c in enumerate(daily) if i != 10]
        engine._get_candles_with_retry = lambda *_args, **_kwargs: daily_with_gap  # type: ignore[assignment]
        with patch("okx_quant.engine.time.time", return_value=(base_ts + 55 * day_ms) / 1000):
            self.assertEqual(engine._build_live_daily_direction_filter_bias(entry, config), ["neutral"])

    def test_reapai_ma50_v2_uses_23_hour_close_available_at_beijing_midnight(self) -> None:
        engine = StrategyEngine(object(), lambda _message: None)
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP", bar="1H", ema_period=21, trend_ema_period=55,
            atr_period=10, atr_stop_multiplier=Decimal("2"), atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"), trade_mode="cross", signal_mode="long_only",
            position_mode="long_short", environment="demo", tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID, daily_filter_enabled=True,
            daily_filter_boundary="bjt_00", daily_filter_mode="close_vs_ma",
            daily_filter_scope="both", daily_filter_ma_type="ma", daily_filter_period=50,
        )
        day_ms = 86_400_000
        hour_ms = 3_600_000
        base_ts = (1_700_000_000_000 // day_ms) * day_ms + 16 * hour_ms
        daily = [
            Candle(base_ts + i * day_ms, Decimal("100"), Decimal("101"), Decimal("99"),
                   Decimal("100"), Decimal("1"), True)
            for i in range(54)
        ]
        daily.append(Candle(base_ts + 54 * day_ms, Decimal("100"), Decimal("111"), Decimal("99"),
                            Decimal("110"), Decimal("1"), True))
        hourly_23 = [Candle(base_ts + 55 * day_ms - hour_ms, Decimal("100"), Decimal("101"),
                            Decimal("99"), Decimal("100"), Decimal("1"), True)]
        engine._load_daily_filter_confirmed_candles = lambda *_args: daily  # type: ignore[assignment]

        with patch("okx_quant.engine.time.time", return_value=(base_ts + 55 * day_ms) / 1000):
            bias = engine._build_live_daily_direction_filter_bias(hourly_23, config)

        self.assertEqual(bias, ["long"])

    def test_reapai_ma50_v2_requires_verified_exchange_hedge_mode_before_open(self) -> None:
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP", bar="1H", ema_period=21, trend_ema_period=55,
            atr_period=10, atr_stop_multiplier=Decimal("2"), atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"), trade_mode="cross", signal_mode="short_only",
            position_mode="long_short", environment="demo", tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID, daily_filter_enabled=True,
            daily_filter_boundary="bjt_00", daily_filter_mode="close_vs_ma",
            daily_filter_scope="both", daily_filter_ma_type="ma", daily_filter_period=50,
        )
        credentials = Credentials("key", "secret", "passphrase")
        instrument = Instrument("ETH-USDT-SWAP", "SWAP", Decimal("0.1"), Decimal("1"),
                                Decimal("1"), "live")
        engine = StrategyEngine(
            type("Client", (), {"_get_account_config_cached": lambda *_: type("Acct", (), {"position_mode": "net_mode"})()})(),
            lambda _message: None,
        )

        with self.assertRaisesRegex(RuntimeError, "OKX 实际持仓模式"):
            engine._require_reapai_ma50_v2_hedge_mode(credentials, config, instrument)

        engine._client._get_account_config_cached = lambda *_: type("Acct", (), {"position_mode": "long_short_mode"})()
        engine._require_reapai_ma50_v2_hedge_mode(credentials, config, instrument)

    def test_reapai_s273_eth_short_startup_chase_reaches_pre_submit_gate(self) -> None:
        candles = self._make_candles([str(2000 + index) for index in range(120)])
        opened: list[dict[str, object]] = []
        engine = StrategyEngine(
            object(),  # type: ignore[arg-type]
            lambda _message: None,
            strategy_name="EMA55 slope short",
            session_id="S273",
        )
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._build_live_daily_direction_filter_bias = lambda entry, _config: ["short"] * len(entry)  # type: ignore[assignment]
        engine._open_local_position = lambda *args, **kwargs: (  # type: ignore[assignment]
            opened.append(kwargs)
            or FilledPosition(
                ord_id="mock-fill",
                cl_ord_id=None,
                inst_id="ETH-USDT-SWAP",
                side="sell",
                close_side="buy",
                pos_side="short",
                size=Decimal("0.01"),
                entry_price=Decimal("2000"),
                entry_ts=1,
            )
        )
        engine._build_local_protection_plan = lambda *args, **kwargs: object()  # type: ignore[assignment]
        engine._monitor_ema55_slope_short_local_exit = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._wait_for_trade_settlement = lambda: False  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP", bar="1H", ema_period=21, trend_ema_period=55,
            atr_period=10, atr_stop_multiplier=Decimal("2"), atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"), trade_mode="cross", signal_mode="short_only",
            position_mode="long_short", environment="demo", tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID, poll_seconds=1,
            startup_chase_current_signal=True, startup_chase_window_seconds=0,
            daily_filter_enabled=True, daily_filter_boundary="bjt_00",
            daily_filter_mode="close_vs_ma", daily_filter_scope="both",
            daily_filter_ma_type="ma", daily_filter_period=50,
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP", inst_type="SWAP", tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"), min_size=Decimal("0.01"), state="live",
        )
        credentials = Credentials("mock-key", "mock-secret", "mock-passphrase")

        def evaluate(_candles, _config, **_kwargs):  # noqa: ANN001
            return SignalDecision(
                signal="short", reason="S273 current short signal", candle_ts=candles[-1].ts,
                entry_reference=Decimal("2000"), atr_value=Decimal("10"), ema_value=Decimal("2010"),
            )

        with patch("okx_quant.engine.evaluate_ema55_slope_short_signal", new=evaluate):
            engine._run_ema55_slope_short_local_strategy(credentials, config, instrument, instrument)

        self.assertEqual(len(opened), 1)
        self.assertEqual(opened[0]["signal"], "short")

    def test_reapai_v2_recovered_long_gate_denies_submit_api(self) -> None:
        candles = self._make_candles([str(2000 + index) for index in range(81)])
        counters = {"cancel": 0, "submit_api": 0}

        class _StopStub:
            def __init__(self) -> None:
                self.stopped = False

            def is_set(self) -> bool:
                return self.stopped

            def wait(self, _timeout: float) -> bool:
                self.stopped = True
                return True

        engine = StrategyEngine(object(), lambda _message: None)  # type: ignore[arg-type]
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-restored", state="live", side="buy", ord_type="limit",
            price=Decimal("2300"), avg_price=None, size=Decimal("0.01"),
            filled_size=Decimal("0"), raw={},
        )
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]

        def deny_gate(_candles, _config, decision):  # noqa: ANN001
            return SignalDecision(
                signal=None, reason="daily gate denied", candle_ts=decision.candle_ts,
                entry_reference=decision.entry_reference, atr_value=decision.atr_value,
                ema_value=decision.ema_value,
            )

        engine._apply_live_daily_filter_to_decision = deny_gate  # type: ignore[assignment]

        def cancel(*_args, **_kwargs):  # noqa: ANN001
            counters["cancel"] += 1
            return CancelActiveOrderResult("canceled")

        engine._cancel_active_order = cancel  # type: ignore[assignment]
        engine._evaluate_dynamic_signal_decision = lambda *_args, **_kwargs: SignalDecision(  # type: ignore[assignment]
            signal="long", reason="new long signal", candle_ts=candles[-1].ts,
            entry_reference=Decimal("2310"), atr_value=Decimal("10"), ema_value=Decimal("2315"),
        )
        engine._require_reapai_ma50_v2_hedge_mode = lambda *_args: None  # type: ignore[assignment]

        def submit_api(*_args, **_kwargs):  # noqa: ANN001
            counters["submit_api"] += 1
            return OkxOrderResult(ord_id="ord-new", cl_ord_id="cl-new", s_code="0", s_msg="accepted", raw={})

        engine._submit_order_with_recovery = submit_api  # type: ignore[assignment]
        engine._next_client_order_id = lambda *, role: f"{role}-mock"  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP", bar="1H", ema_period=21, trend_ema_period=55,
            big_ema_period=233, atr_period=10, atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"), order_size=Decimal("0.01"), trade_mode="cross",
            signal_mode="long_only", position_mode="long_short", environment="demo",
            tp_sl_trigger_type="mark", strategy_id=STRATEGY_DYNAMIC_LONG_ID, poll_seconds=1,
            daily_filter_enabled=True, daily_filter_boundary="bjt_00", daily_filter_mode="close_vs_ma",
            daily_filter_scope="both", daily_filter_ma_type="ma", daily_filter_period=50,
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP", inst_type="SWAP", tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"), min_size=Decimal("0.01"), state="live",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-restored", cl_ord_id="cl-restored", candle_ts=candles[-2].ts,
            entry_reference=Decimal("2300"), stop_loss=Decimal("2280"), take_profit=Decimal("2340"),
            stop_loss_algo_cl_ord_id=None, size=Decimal("0.01"), side="buy", signal="long",
        )

        engine._resume_dynamic_exchange_pending_order_loop(
            None, config, instrument, active_order=active_order,  # type: ignore[arg-type]
        )

        self.assertEqual(counters["cancel"], 1)
        self.assertEqual(counters["submit_api"], 0)

    def test_load_daily_filter_confirmed_candles_uses_hourly_history_for_bjt_boundary(self) -> None:
        requested: list[tuple[str, str, int, int]] = []

        class _StubClient:
            def get_candles_history_range(
                self,
                inst_id: str,
                bar: str,
                *,
                start_ts: int,
                end_ts: int,
                limit: int = 0,
                preload_count: int = 0,
            ) -> list[Candle]:
                requested.append((inst_id, bar, start_ts, end_ts))
                candles: list[Candle] = []
                base_ts = 1_700_000_000_000
                for index in range(24 * 10):
                    ts = base_ts + index * 3_600_000
                    open_price = Decimal("100") + Decimal(index)
                    close_price = open_price + Decimal("1")
                    candles.append(
                        Candle(
                            ts=ts,
                            open=open_price,
                            high=close_price + Decimal("1"),
                            low=open_price - Decimal("1"),
                            close=close_price,
                            volume=Decimal("1"),
                            confirmed=True,
                        )
                    )
                return candles

        engine = StrategyEngine(_StubClient(), lambda _message: None)
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="15m",
            ema_period=21,
            trend_ema_period=55,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            daily_filter_enabled=True,
            daily_filter_boundary="bjt_08",
            daily_filter_mode="close_vs_ma",
            daily_filter_scope="long_only",
            daily_filter_ma_type="ema",
            daily_filter_period=5,
        )
        entry_candles = [
            Candle(
                ts=1_700_000_000_000 + index * 900_000,
                open=Decimal("100"),
                high=Decimal("101"),
                low=Decimal("99"),
                close=Decimal("100"),
                volume=Decimal("1"),
                confirmed=True,
            )
            for index in range(20)
        ]

        daily_candles = engine._load_daily_filter_confirmed_candles(config, entry_candles)

        self.assertTrue(daily_candles)
        self.assertEqual(requested[0][0], "BTC-USDT-SWAP")
        self.assertEqual(requested[0][1], "1H")

    def test_router_runs_dynamic_mtf_signal_only_as_dynamic_strategy(self) -> None:
        calls: list[str] = []

        class _StopEvent:
            def set(self) -> None:
                calls.append("stopped")

        class _StubEngine:
            _stop_event = _StopEvent()

            def _get_instrument_with_retry(self, inst_id: str) -> Instrument:
                return Instrument(
                    inst_id=inst_id,
                    inst_type="SWAP",
                    tick_size=Decimal("0.1"),
                    lot_size=Decimal("1"),
                    min_size=Decimal("1"),
                    state="live",
                )

            def _run_dynamic_signal_only_v2(self, config: StrategyConfig, instrument: Instrument) -> None:
                calls.append(f"dynamic:{config.strategy_id}:{instrument.inst_id}")

            def _notify_error(self, config: StrategyConfig, message: str) -> None:
                calls.append(f"error:{message}")

            def _logger(self, message: str) -> None:
                calls.append(f"log:{message}")

        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="15m",
            ema_period=2,
            trend_ema_period=3,
            big_ema_period=4,
            atr_period=2,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_MTF_LONG_ID,
            run_mode="signal_only",
        )

        EngineStrategyRouter(_StubEngine()).run(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
        )

        self.assertIn("dynamic:ema_dynamic_mtf_long:BTC-USDT-SWAP", calls)
        self.assertNotIn("error:", "".join(calls))

    def test_router_runs_ema55_slope_short_local_strategy_via_registry(self) -> None:
        calls: list[str] = []

        class _StopEvent:
            def set(self) -> None:
                calls.append("stopped")

        class _StubEngine:
            _stop_event = _StopEvent()

            def _get_instrument_with_retry(self, inst_id: str) -> Instrument:
                return Instrument(
                    inst_id=inst_id,
                    inst_type="SWAP",
                    tick_size=Decimal("0.1"),
                    lot_size=Decimal("1"),
                    min_size=Decimal("1"),
                    state="live",
                )

            def _run_ema55_slope_short_local_strategy(
                self,
                credentials: Credentials,
                config: StrategyConfig,
                signal_instrument: Instrument,
                trade_instrument: Instrument,
            ) -> None:
                calls.append(
                    f"slope-local:{config.strategy_id}:{signal_instrument.inst_id}:{trade_instrument.inst_id}"
                )

            def _notify_error(self, config: StrategyConfig, message: str) -> None:
                calls.append(f"error:{message}")

            def _logger(self, message: str) -> None:
                calls.append(f"log:{message}")

        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            trade_inst_id="BTC-USDT-SWAP",
            bar="1H",
            ema_period=55,
            trend_ema_period=55,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
            tp_sl_mode="local_trade",
            entry_side_mode="follow_signal",
            run_mode="trade",
        )

        EngineStrategyRouter(_StubEngine()).run(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
        )

        self.assertIn(
            "slope-local:ema55_slope_short:BTC-USDT-SWAP:BTC-USDT-SWAP",
            calls,
        )
        self.assertNotIn("error:", "".join(calls))

    def test_determine_order_size_uses_contract_value_for_linear_swap_risk_amount(self) -> None:
        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
            settle_ccy="USDT",
            ct_val=Decimal("0.01"),
            ct_mult=Decimal("1"),
            ct_val_ccy="BTC",
        )
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="4H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            risk_amount=Decimal("20"),
        )

        size = determine_order_size(
            instrument=instrument,
            config=config,
            entry_price=Decimal("77628.1"),
            stop_loss=Decimal("76401.8"),
            risk_price_compatible=True,
        )

        self.assertEqual(size, Decimal("1.63"))

    def test_determine_order_size_without_contract_value_keeps_spot_style_risk_math(self) -> None:
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            risk_amount=Decimal("20"),
        )

        size = determine_order_size(
            instrument=instrument,
            config=config,
            entry_price=Decimal("2400"),
            stop_loss=Decimal("2398"),
            risk_price_compatible=True,
        )

        self.assertEqual(size, Decimal("10"))

    def test_determine_order_size_raises_nonfatal_error_when_below_min_contract(self) -> None:
        instrument = Instrument(
            inst_id="BNB-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
            settle_ccy="USDT",
            ct_val=Decimal("0.01"),
            ct_mult=Decimal("1"),
            ct_val_ccy="BNB",
        )
        config = StrategyConfig(
            inst_id="BNB-USDT-SWAP",
            bar="5m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            risk_amount=Decimal("0.2"),
        )

        with self.assertRaises(OrderSizeTooSmallError) as ctx:
            determine_order_size(
                instrument=instrument,
                config=config,
                entry_price=Decimal("650"),
                stop_loss=Decimal("700"),
                risk_price_compatible=True,
            )

        detail = str(ctx.exception)
        self.assertIn("小于最小下单量 1张（折合0.01 BNB）", detail)
        self.assertIn("当前至少需要风险金 0.5 才能下最小一笔", detail)

    def test_format_size_with_contract_equivalent_for_linear_swap(self) -> None:
        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
            settle_ccy="USDT",
            ct_val=Decimal("0.01"),
            ct_mult=Decimal("1"),
            ct_val_ccy="BTC",
        )

        text = _format_size_with_contract_equivalent(instrument, Decimal("1.63"))

        self.assertEqual(text, "1.63\u5f20\uff08\u6298\u54080.0163 BTC\uff09")

    def test_trade_fill_pnl_text_for_close_uses_contract_value_multiplier(self) -> None:
        position = FilledPosition(
            ord_id="ord-1",
            cl_ord_id="cl-1",
            inst_id="BTC-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side="long",
            size=Decimal("1.63"),
            entry_price=Decimal("77330.4"),
            entry_ts=0,
            price_delta_multiplier=Decimal("0.01"),
        )

        trade_pnl = StrategyEngine._trade_fill_pnl_text_for_close(
            position,
            fill_size=Decimal("1.63"),
            fill_price=Decimal("76390"),
        )

        self.assertEqual(trade_pnl, "-15.32852")

    def test_trade_fill_pnl_text_for_close_prefers_trade_instrument_multiplier_when_position_cache_is_wrong(self) -> None:
        position = FilledPosition(
            ord_id="ord-1",
            cl_ord_id="cl-1",
            inst_id="BTC-USDT-SWAP",
            side="sell",
            close_side="buy",
            pos_side="short",
            size=Decimal("0.83"),
            entry_price=Decimal("64192.3"),
            entry_ts=0,
            price_delta_multiplier=Decimal("1"),
        )
        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
            settle_ccy="USDT",
            ct_val=Decimal("0.01"),
            ct_mult=Decimal("1"),
            ct_val_ccy="BTC",
        )

        trade_pnl = StrategyEngine._trade_fill_pnl_text_for_close(
            position,
            fill_size=Decimal("0.83"),
            fill_price=Decimal("63523.3"),
            trade_instrument=instrument,
        )

        self.assertEqual(trade_pnl, "5.5527")

    def test_long_signal_is_detected(self) -> None:
        candles = [
            Candle(1, Decimal("100"), Decimal("101"), Decimal("99"), Decimal("100"), Decimal("1"), True),
            Candle(2, Decimal("100"), Decimal("101"), Decimal("98"), Decimal("99"), Decimal("1"), True),
            Candle(3, Decimal("99"), Decimal("100"), Decimal("97"), Decimal("98"), Decimal("1"), True),
            Candle(4, Decimal("98"), Decimal("99"), Decimal("95"), Decimal("96"), Decimal("1"), True),
            Candle(5, Decimal("96"), Decimal("106"), Decimal("95"), Decimal("104"), Decimal("1"), True),
        ]
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="15m",
            ema_period=2,
            trend_ema_period=2,
            big_ema_period=3,
            atr_period=2,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="both",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            entry_reference_ema_period=2,
        )
        decision = EmaAtrStrategy().evaluate(candles, config)
        self.assertEqual(decision.signal, "long")
        self.assertIsNotNone(decision.atr_value)

    def test_long_breakout_blocked_when_small_ema_not_above_trend_ema(self) -> None:
        seq = ["100"] * 35
        for price in range(100, 59, -2):
            seq.append(str(price))
        seq.extend(["61", "88"])
        candles = self._make_candles(seq)
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="15m",
            ema_period=5,
            trend_ema_period=21,
            big_ema_period=233,
            atr_period=2,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="both",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            entry_reference_ema_period=10,
        )

        decision = EmaAtrStrategy().evaluate(candles, config)

        self.assertIsNone(decision.signal)
        self.assertIn("未在", decision.reason)
        self.assertIn("EMA21", decision.reason)

    def test_order_plan_builds_tp_and_sl(self) -> None:
        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="15m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="both",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_ID,
        )
        plan = build_order_plan(
            instrument=instrument,
            config=config,
            order_size=Decimal("2"),
            signal="long",
            entry_reference=Decimal("2500"),
            atr_value=Decimal("10"),
            candle_ts=1,
        )
        self.assertEqual(plan.side, "buy")
        self.assertEqual(plan.pos_side, "long")
        self.assertEqual(plan.stop_loss, Decimal("2480"))
        self.assertEqual(plan.take_profit, Decimal("2540"))

    def test_dynamic_long_strategy_can_use_okx托管止盈止损(self) -> None:
        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="4H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
        )

        self.assertTrue(can_use_exchange_managed_orders(config, instrument, instrument))

    def test_dynamic_short_strategy_can_use_okx托管止盈止损(self) -> None:
        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="4H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_SHORT_ID,
        )

        self.assertTrue(can_use_exchange_managed_orders(config, instrument, instrument))


    def test_dynamic_strategy_cannot_use_okx_when_symbols_differ(self) -> None:
        signal_instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
        )
        trade_instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="4H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
        )

        self.assertFalse(can_use_exchange_managed_orders(config, signal_instrument, trade_instrument))

    def test_fixed_entry_side_mode_only_supported_in_local_trade_mode(self) -> None:
        self.assertTrue(supports_fixed_entry_side_mode(STRATEGY_DYNAMIC_ID, "trade", "local_trade"))
        self.assertFalse(supports_fixed_entry_side_mode(STRATEGY_DYNAMIC_ID, "trade", "exchange"))
        self.assertFalse(supports_fixed_entry_side_mode(STRATEGY_DYNAMIC_ID, "signal_only", "local_trade"))
        self.assertFalse(supports_fixed_entry_side_mode(STRATEGY_EMA5_EMA8_ID, "trade", "local_trade"))

    def test_fixed_entry_side_mode_support_reason_describes_okx_managed_lock(self) -> None:
        reason = fixed_entry_side_mode_support_reason(STRATEGY_DYNAMIC_ID, "trade", "exchange")
        self.assertIsNotNone(reason)
        self.assertIn("OKX 托管模式当前只支持跟随信号", str(reason))

    def test_fixed_entry_side_mode_support_reason_uses_generic_follow_signal_lock(self) -> None:
        reason = fixed_entry_side_mode_support_reason(STRATEGY_EMA5_EMA8_ID, "trade", "local_trade")
        self.assertEqual(reason, "当前策略只支持跟随信号。")

    def test_validate_entry_side_mode_support_rejects_fixed_sell_in_okx_managed_mode(self) -> None:
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_ID,
            tp_sl_mode="exchange",
            entry_side_mode="fixed_sell",
        )

        with self.assertRaises(RuntimeError) as ctx:
            validate_entry_side_mode_support(config)

        self.assertIn("只支持跟随信号", str(ctx.exception))

    def test_validate_entry_side_mode_support_allows_fixed_sell_in_local_trade_mode(self) -> None:
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_ID,
            tp_sl_mode="local_trade",
            entry_side_mode="fixed_sell",
        )

        validate_entry_side_mode_support(config)

    def test_dynamic_live_stop_locks_1r_at_2r(self) -> None:
        stop_loss, next_take_profit, next_trigger_r, moved = _advance_dynamic_stop_live(
            direction="long",
            current_price=Decimal("120.1"),
            entry_price=Decimal("100"),
            risk_per_unit=Decimal("10"),
            current_stop_loss=Decimal("90"),
            next_trigger_r=2,
            tick_size=Decimal("0.1"),
        )

        self.assertTrue(moved)
        self.assertEqual(stop_loss, Decimal("110.1"))
        self.assertEqual(next_take_profit, Decimal("130.1"))
        self.assertEqual(next_trigger_r, 3)

    def test_dynamic_live_stop_locks_2r_at_3r(self) -> None:
        stop_loss, next_take_profit, next_trigger_r, moved = _advance_dynamic_stop_live(
            direction="long",
            current_price=Decimal("130.1"),
            entry_price=Decimal("100"),
            risk_per_unit=Decimal("10"),
            current_stop_loss=Decimal("110.1"),
            next_trigger_r=3,
            tick_size=Decimal("0.1"),
        )

        self.assertTrue(moved)
        self.assertEqual(stop_loss, Decimal("120.1"))
        self.assertEqual(next_take_profit, Decimal("140.1"))
        self.assertEqual(next_trigger_r, 4)

    def test_dynamic_stop_recovery_infers_next_stage_from_exchange_stop(self) -> None:
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
        )

        first_stage = _infer_dynamic_next_trigger_r_from_stop(
            direction="long",
            entry_price=Decimal("100"),
            current_stop_loss=Decimal("90"),
            risk_per_unit=Decimal("10"),
            tick_size=Decimal("0.1"),
            config=config,
        )
        after_break_even = _infer_dynamic_next_trigger_r_from_stop(
            direction="long",
            entry_price=Decimal("100"),
            current_stop_loss=Decimal("100.1"),
            risk_per_unit=Decimal("10"),
            tick_size=Decimal("0.1"),
            config=config,
        )

        self.assertEqual(first_stage, 2)
        self.assertGreater(after_break_even, first_stage)

    def test_dynamic_live_stop_can_move_to_break_even_plus_two_taker_fees_at_2r(self) -> None:
        stop_loss, next_take_profit, next_trigger_r, moved = _advance_dynamic_stop_live(
            direction="long",
            current_price=Decimal("120.1"),
            entry_price=Decimal("100"),
            risk_per_unit=Decimal("10"),
            current_stop_loss=Decimal("90"),
            next_trigger_r=2,
            tick_size=Decimal("0.1"),
            two_r_break_even=True,
        )

        self.assertTrue(moved)
        self.assertEqual(stop_loss, Decimal("100.1"))
        self.assertEqual(next_take_profit, Decimal("130.1"))
        self.assertEqual(next_trigger_r, 3)

    def test_engine_client_order_id_uses_ascii_only_tokens(self) -> None:
        class _HistoryClient:
            @staticmethod
            def get_positions_history(credentials, *, environment: str, inst_types: tuple[str, ...], limit: int):  # noqa: ANN001,ARG004
                return []

        engine = StrategyEngine(
            object(),  # type: ignore[arg-type]
            lambda *_: None,
            strategy_name="EMA 动态委托-多头",
            session_id="S01-测试",
        )

        client_order_id = engine._next_client_order_id(role="entry")

        self.assertTrue(client_order_id.isascii())
        self.assertTrue(client_order_id.startswith("9b182c653bfd49BC"))
        self.assertRegex(client_order_id[16:], r"^[a-z0-9]+$")
        self.assertLessEqual(len(client_order_id), 32)

    def test_idle_signal_wait_seconds_caps_hourly_polling_to_one_minute(self) -> None:
        self.assertEqual(_idle_signal_wait_seconds("1H", 10, now_ts=1000.0), 60.0)

    def test_idle_signal_wait_seconds_keeps_upcoming_close_window(self) -> None:
        self.assertEqual(_idle_signal_wait_seconds("1H", 10, now_ts=3590.0), 20.0)

    def test_startup_signal_gate_skips_old_signal_when_window_disabled(self) -> None:
        gate = StartupSignalGateState(started_at_ms=180_000, chase_window_seconds=0)

        should_skip, message = _should_skip_startup_signal(
            gate,
            signal="long",
            candle_ts=60_000,
            bar="1m",
        )

        self.assertTrue(should_skip)
        self.assertIn("启动默认不追老信号", message or "")
        self.assertEqual(gate.blocked_signal, "long")

        repeated_skip, repeated_message = _should_skip_startup_signal(
            gate,
            signal="long",
            candle_ts=120_000,
            bar="1m",
        )
        self.assertTrue(repeated_skip)
        self.assertIsNone(repeated_message)

    def test_startup_signal_gate_allows_fresh_signal_within_chase_window(self) -> None:
        gate = StartupSignalGateState(started_at_ms=180_000, chase_window_seconds=45)

        should_skip, message = _should_skip_startup_signal(
            gate,
            signal="long",
            candle_ts=90_000,
            bar="1m",
        )

        self.assertFalse(should_skip)
        self.assertIn("启动追单窗口内接管当前波段", message or "")
        self.assertIsNone(gate.blocked_signal)

    def test_startup_signal_gate_allows_old_signal_when_chase_current_signal_enabled(self) -> None:
        gate = StartupSignalGateState(
            started_at_ms=180_000,
            chase_window_seconds=0,
            chase_current_signal=True,
        )

        should_skip, message = _should_skip_startup_signal(
            gate,
            signal="short",
            candle_ts=60_000,
            bar="1m",
        )

        self.assertFalse(should_skip)
        self.assertIn("启动追当前信号，本次接管当前波段", message or "")
        self.assertIsNone(gate.blocked_signal)

    def test_startup_signal_gate_is_disabled_for_normal_reentry_after_manual_close(self) -> None:
        gate = StartupSignalGateState(
            started_at_ms=180_000,
            chase_window_seconds=0,
            blocked_signal="long",
            startup_gate_enabled=False,
        )

        should_skip, message = _should_skip_startup_signal(
            gate,
            signal="long",
            candle_ts=60_000,
            bar="1m",
        )

        self.assertFalse(should_skip)
        self.assertIsNone(message)

    def test_manual_close_reentry_request_is_one_shot(self) -> None:
        engine = StrategyEngine(object(), lambda *_: None)

        engine.mark_manual_flatten()
        engine.resume_automatic_trade_management()

        self.assertTrue(engine.consume_manual_close_reentry_request())
        self.assertFalse(engine.consume_manual_close_reentry_request())

    def test_startup_takeover_skips_when_current_price_has_crossed_stop(self) -> None:
        messages: list[str] = []
        gate = StartupSignalGateState(
            started_at_ms=180_000,
            chase_window_seconds=0,
            chase_current_signal=True,
        )
        engine = StrategyEngine(
            object(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S-startup-stop",
        )
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2279")  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
        )

        should_skip, message = engine._should_skip_startup_takeover_when_stop_crossed(
            gate,
            config,
            signal="long",
            candle_ts=60_000,
            trigger_inst_id="ETH-USDT-SWAP",
            stop_loss=Decimal("2280"),
        )

        self.assertTrue(should_skip)
        self.assertEqual(gate.blocked_signal, "long")
        self.assertIn("当前价已低于等于止损", message or "")

    def test_cross_exchange_strategy_skips_old_signal_when_startup_window_disabled(self) -> None:
        messages: list[str] = []
        submit_calls = {"count": 0}
        candles = self._make_candles([str(2000 + index) for index in range(260)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False
                self._wait_calls = 0

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, _timeout: float) -> bool:
                self._wait_calls += 1
                if self._wait_calls >= 2:
                    self._stopped = True
                return self._stopped

        class _HistoryClient:
            @staticmethod
            def get_positions_history(credentials, *, environment: str, inst_types: tuple[str, ...], limit: int):  # noqa: ANN001,ARG004
                return []

        engine = StrategyEngine(
            object(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 突破做多策略",
            session_id="S-startup-skip",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._submit_order_with_recovery = lambda *_args, **_kwargs: submit_calls.__setitem__("count", submit_calls["count"] + 1)  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_EMA_BREAKOUT_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            startup_chase_window_seconds=0,
            take_profit_mode="fixed",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="long",
                reason="突破成立",
                candle_ts=60_000,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
                signal_candle_high=Decimal("2315"),
                signal_candle_low=Decimal("2295"),
            )

        with patch("okx_quant.engine.time.time", return_value=180.0), patch(
            "okx_quant.engine.EmaAtrStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_cross_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 0)
        self.assertTrue(any("启动默认不追老信号" in message for message in messages))

    def test_cross_exchange_strategy_accepts_old_signal_within_startup_window(self) -> None:
        messages: list[str] = []
        submit_calls = {"count": 0}
        candles = self._make_candles([str(2000 + index) for index in range(260)])

        engine = StrategyEngine(
            _HistoryClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 突破做多策略",
            session_id="S-startup-chase",
        )
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2305")  # type: ignore[assignment]

        def _fake_submit(*_args, **_kwargs) -> OkxOrderResult:  # noqa: ANN001
            submit_calls["count"] += 1
            return OkxOrderResult(
                ord_id="ord-cross-1",
                cl_ord_id="cl-cross-1",
                s_code="0",
                s_msg="accepted",
                raw={},
            )

        engine._submit_order_with_recovery = _fake_submit  # type: ignore[assignment]
        engine._wait_for_order_fill = lambda *args, **kwargs: FilledPosition(  # type: ignore[assignment]
            ord_id="ord-cross-1",
            cl_ord_id="cl-cross-1",
            inst_id="ETH-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side="long",
            size=Decimal("0.01"),
            entry_price=Decimal("2300"),
            entry_ts=181_000,
        )
        engine._notify_trade_fill = lambda *args, **kwargs: None  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_EMA_BREAKOUT_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            startup_chase_window_seconds=180,
            take_profit_mode="fixed",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="long",
                reason="突破成立",
                candle_ts=60_000,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
                signal_candle_high=Decimal("2315"),
                signal_candle_low=Decimal("2295"),
            )

        with patch("okx_quant.engine.time.time", return_value=180.0), patch(
            "okx_quant.engine.EmaAtrStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_cross_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 1)
        self.assertTrue(any("启动追单窗口内接管当前波段" in message for message in messages))

    def test_cross_exchange_strategy_skips_startup_takeover_when_current_price_crosses_stop(self) -> None:
        messages: list[str] = []
        submit_calls = {"count": 0}
        candles = self._make_candles([str(2000 + index) for index in range(260)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, _timeout: float) -> bool:
                self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            object(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 突破做多策略",
            session_id="S-startup-stop-cross",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2279")  # type: ignore[assignment]
        engine._submit_order_with_recovery = lambda *_args, **_kwargs: submit_calls.__setitem__("count", submit_calls["count"] + 1)  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_EMA_BREAKOUT_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            startup_chase_current_signal=True,
            startup_chase_window_seconds=0,
            take_profit_mode="fixed",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="long",
                reason="突破成立",
                candle_ts=60_000,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
                signal_candle_high=Decimal("2315"),
                signal_candle_low=Decimal("2295"),
            )

        with patch("okx_quant.engine.time.time", return_value=180.0), patch(
            "okx_quant.engine.EmaAtrStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_cross_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 0)
        self.assertTrue(any("当前价已低于等于止损" in message for message in messages))

    def test_ema55_slope_signal_only_accepts_old_signal_when_chase_current_signal_enabled(self) -> None:
        messages: list[str] = []
        notify_calls = {"count": 0}
        candles = self._make_candles([str(2000 + index) for index in range(120)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, _timeout: float) -> bool:
                self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            object(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="均线斜率做空",
            session_id="S-slope-chase",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._notify_signal = lambda *args, **kwargs: notify_calls.__setitem__("count", notify_calls["count"] + 1)  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            startup_chase_current_signal=True,
            startup_chase_window_seconds=0,
            take_profit_mode="dynamic",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="short",
                reason="斜率转空",
                candle_ts=60_000,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
                signal_candle_high=Decimal("2315"),
                signal_candle_low=Decimal("2295"),
            )

        with patch("okx_quant.engine.time.time", return_value=180.0), patch(
            "okx_quant.engine.evaluate_ema55_slope_short_signal",
            new=_fake_evaluate,
        ):
            engine._run_ema55_slope_short_signal_only(config, instrument)

        self.assertEqual(notify_calls["count"], 1)
        self.assertTrue(any("启动追当前信号，本次接管当前波段" in message for message in messages))

    def test_dynamic_exchange_strategy_skips_startup_takeover_when_current_price_crosses_stop(self) -> None:
        messages: list[str] = []
        submit_calls = {"count": 0}
        candles = self._make_candles([str(2000 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, _timeout: float) -> bool:
                self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            object(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S-dyn-startup-stop",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2279")  # type: ignore[assignment]
        engine._submit_dynamic_limit_entry_order = lambda *_args, **_kwargs: submit_calls.__setitem__("count", submit_calls["count"] + 1)  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            startup_chase_current_signal=True,
            startup_chase_window_seconds=0,
            take_profit_mode="dynamic",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="long",
                reason="趋势成立",
                candle_ts=60_000,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
            )

        with patch("okx_quant.engine.time.time", return_value=180.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 0)
        self.assertTrue(any("当前价已低于等于止损" in message for message in messages))

    def test_dynamic_exchange_strategy_skips_fresh_order_when_current_price_crosses_stop(self) -> None:
        messages: list[str] = []
        submit_calls = {"count": 0}
        candles = self._make_candles([str(2000 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, _timeout: float) -> bool:
                self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            object(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托做多",
            session_id="S-dyn-stop-cross",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2279")  # type: ignore[assignment]
        engine._submit_dynamic_limit_entry_order = lambda *_args, **_kwargs: submit_calls.__setitem__("count", submit_calls["count"] + 1)  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            take_profit_mode="dynamic",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="long",
                reason="趋势成立",
                candle_ts=_candles[-1].ts,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 0)
        self.assertTrue(any("当前动态挂单已跳过" in message for message in messages))
        self.assertTrue(any("当前价已低于等于止损" in message for message in messages))

    def test_dynamic_exchange_strategy_continues_after_round_trip_and_respects_wave_limit(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        submit_calls = {"count": 0}
        candles = self._make_candles([str(2000 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False
                self._wait_calls = 0

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._wait_calls += 1
                if self._wait_calls >= 2:
                    self._stopped = True
                return self._stopped

        class _HistoryClient:
            @staticmethod
            def get_positions_history(credentials, *, environment: str, inst_types: tuple[str, ...], limit: int):  # noqa: ANN001,ARG004
                return []

        engine = StrategyEngine(
            _HistoryClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2305")  # type: ignore[assignment]
        engine._monitor_exchange_managed_position_until_closed = lambda *args, **kwargs: None  # type: ignore[assignment]

        def _fake_submit(*_args, **_kwargs) -> OkxOrderResult:  # noqa: ANN001
            submit_calls["count"] += 1
            return OkxOrderResult(
                ord_id="ord-live-1",
                cl_ord_id="cl-live-1",
                s_code="0",
                s_msg="accepted",
                raw={},
            )

        engine._submit_order_with_recovery = _fake_submit  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-live-1",
            state="filled",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=Decimal("2299"),
            size=Decimal("0.01"),
            filled_size=Decimal("0.01"),
            raw={},
        )

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            max_entries_per_trend=1,
            take_profit_mode="fixed",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="long",
                reason="趋势成立",
                candle_ts=_candles[-1].ts,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 1)
        self.assertTrue(any("仓位关闭已确认" in message for message in messages))
        self.assertFalse(any("第1波趋势开仓次数已达上限" in message for message in messages))

    def test_dynamic_exchange_strategy_waits_next_candle_before_second_entry_in_same_wave(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        submit_calls = {"count": 0}
        evaluate_calls = 0
        candles = self._make_candles([str(2000 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False
                self._wait_calls = 0

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._wait_calls += 1
                if self._wait_calls >= 2:
                    self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2305")  # type: ignore[assignment]
        engine._monitor_exchange_managed_position_until_closed = lambda *args, **kwargs: None  # type: ignore[assignment]

        def _fake_submit(*_args, **_kwargs) -> OkxOrderResult:  # noqa: ANN001
            submit_calls["count"] += 1
            return OkxOrderResult(
                ord_id="ord-live-1",
                cl_ord_id="cl-live-1",
                s_code="0",
                s_msg="accepted",
                raw={},
            )

        engine._submit_order_with_recovery = _fake_submit  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-live-1",
            state="filled",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=Decimal("2299"),
            size=Decimal("0.01"),
            filled_size=Decimal("0.01"),
            raw={},
        )

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            max_entries_per_trend=2,
            take_profit_mode="fixed",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            nonlocal evaluate_calls
            evaluate_calls += 1
            return SignalDecision(
                signal="long",
                reason="趋势成立",
                candle_ts=_candles[-1].ts,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 1)
        self.assertEqual(evaluate_calls, 1)
        self.assertEqual(waits, [10, 60.0])
        self.assertFalse(any("第1波趋势开仓次数已达上限" in message for message in messages))

    def test_dynamic_exchange_strategy_skips_candles_confirmed_while_position_was_open(self) -> None:
        attempted, accepted, evaluate_calls, waits, _messages = self._run_dynamic_exchange_reentry_probe(
            candle_counts=[80, 80, 82, 82],
            stop_after_waits=2,
        )

        self.assertEqual(attempted, [80])
        self.assertEqual(accepted, [80])
        self.assertEqual(evaluate_calls, 1)
        self.assertEqual(waits, [10, 60.0])

    def test_dynamic_exchange_strategy_reenters_on_first_candle_confirmed_after_close(self) -> None:
        attempted, accepted, evaluate_calls, waits, messages = self._run_dynamic_exchange_reentry_probe(
            candle_counts=[80, 80, 82, 82, 83],
            stop_after_waits=3,
        )

        self.assertEqual(attempted, [80, 83])
        self.assertEqual(accepted, [80, 83])
        self.assertEqual(evaluate_calls, 2)
        self.assertEqual(waits, [10, 60.0, 10])
        self.assertTrue(any("本波第2次委托" in message for message in messages))

    def test_dynamic_exchange_strategy_logs_confirmed_close_before_reentry(self) -> None:
        _attempted, _accepted, _evaluate_calls, _waits, messages = self._run_dynamic_exchange_reentry_probe(
            candle_counts=[80, 80, 82, 82, 83],
            stop_after_waits=3,
        )

        close_index = next(index for index, message in enumerate(messages) if "仓位关闭已确认" in message)
        reentry_index = next(index for index, message in enumerate(messages) if "本波第2次委托" in message)
        self.assertLess(close_index, reentry_index)
        self.assertIn("原开仓ordId=ord-1", messages[close_index])
        self.assertIn("clOrdId=cl-1", messages[close_index])
        self.assertIn("开仓门禁保持关闭", messages[close_index])
        self.assertIn("开始结算归因", messages[close_index])

    def test_dynamic_exchange_strategy_allows_third_entry_after_another_post_close_candle(self) -> None:
        attempted, accepted, evaluate_calls, waits, messages = self._run_dynamic_exchange_reentry_probe(
            candle_counts=[80, 80, 82, 82, 83, 83, 84, 84, 85],
            stop_after_waits=5,
            max_entries_per_trend=3,
        )

        self.assertEqual(attempted, [80, 83, 85])
        self.assertEqual(accepted, [80, 83, 85])
        self.assertEqual(evaluate_calls, 3)
        self.assertEqual(waits, [10, 60.0, 10, 60.0, 10])
        self.assertTrue(any("本波第3次委托" in message for message in messages))

    def test_dynamic_exchange_strategy_stops_reentry_at_configured_wave_limit(self) -> None:
        attempted, accepted, evaluate_calls, waits, messages = self._run_dynamic_exchange_reentry_probe(
            candle_counts=[80, 80, 82, 82, 83, 83, 84, 84, 85],
            stop_after_waits=5,
            max_entries_per_trend=2,
        )

        self.assertEqual(attempted, [80, 83])
        self.assertEqual(accepted, [80, 83])
        self.assertEqual(evaluate_calls, 3)
        self.assertEqual(waits, [10, 60.0, 10, 60.0, 60.0])
        self.assertTrue(any("开仓次数已达上限" in message for message in messages))

    def test_dynamic_exchange_strategy_resets_wave_after_trend_invalidates(self) -> None:
        attempted, accepted, evaluate_calls, waits, messages = self._run_dynamic_exchange_reentry_probe(
            candle_counts=[80, 80, 82, 82, 83, 84],
            stop_after_waits=4,
            max_entries_per_trend=3,
            no_signal_candle_ts={83},
        )

        self.assertEqual(attempted, [80, 84])
        self.assertEqual(accepted, [80, 84])
        self.assertEqual(evaluate_calls, 3)
        self.assertEqual(waits, [10, 60.0, 60.0, 10])
        self.assertTrue(any("第2波趋势开始" in message for message in messages))
        self.assertTrue(any("第2波 | 本波第1次委托" in message for message in messages))

    def test_dynamic_exchange_strategy_waits_next_candle_after_protected_entry_is_rejected(self) -> None:
        attempted, accepted, evaluate_calls, waits, _messages = self._run_dynamic_exchange_reentry_probe(
            candle_counts=[80, 80, 81],
            stop_after_waits=3,
            rejected_candle_ts={80},
        )

        self.assertEqual(attempted, [80, 81])
        self.assertEqual(accepted, [81])
        self.assertEqual(evaluate_calls, 2)
        self.assertEqual(waits, [60.0, 60.0, 10])

    def test_dynamic_exchange_strategy_transfers_to_position_monitor_when_cancel_lookup_finds_fill(self) -> None:
        messages: list[str] = []
        submit_calls = {"count": 0}
        captured_position: dict[str, object] = {}
        first_candles = self._make_candles([str(2000 + index) for index in range(80)])
        second_candles = self._make_candles([str(2000 + index) for index in range(81)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:  # noqa: ARG002
                return self._stopped

        class _StubClient:
            @staticmethod
            def cancel_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                raise OkxApiError("操作全部失败")

            @staticmethod
            def get_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                return OkxOrderStatus(
                    ord_id=ord_id or "ord-live-2",
                    state="filled",
                    side="sell",
                    ord_type="limit",
                    price=Decimal("2315.32"),
                    avg_price=Decimal("2315.11"),
                    size=Decimal("0.01"),
                    filled_size=Decimal("0.01"),
                    raw={},
                )

        stop_stub = _StopStub()
        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-空头",
            session_id="S01",
        )
        engine._stop_event = stop_stub  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]

        candle_batches = iter([first_candles, second_candles])
        engine._get_candles_with_retry = lambda *args, **kwargs: next(candle_batches)  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2305")  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-live-2",
            state="live",
            side="sell",
            ord_type="limit",
            price=Decimal("2315.32"),
            avg_price=None,
            size=Decimal("0.01"),
            filled_size=Decimal("0"),
            raw={},
        )

        def _fake_submit(*_args, **_kwargs) -> OkxOrderResult:  # noqa: ANN001
            submit_calls["count"] += 1
            return OkxOrderResult(
                ord_id="ord-live-2",
                cl_ord_id="cl-live-2",
                s_code="0",
                s_msg="accepted",
                raw={},
            )

        def _fake_monitor(*_args, position: FilledPosition, **_kwargs) -> None:  # noqa: ANN001
            captured_position["ord_id"] = position.ord_id
            captured_position["entry_price"] = position.entry_price
            captured_position["size"] = position.size
            stop_stub._stopped = True

        engine._submit_order_with_recovery = _fake_submit  # type: ignore[assignment]
        engine._monitor_exchange_managed_position_until_closed = _fake_monitor  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_SHORT_ID,
            poll_seconds=10,
            max_entries_per_trend=1,
            take_profit_mode="fixed",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="short",
                reason="趋势成立",
                candle_ts=_candles[-1].ts,
                entry_reference=Decimal("2315.32"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 1)
        self.assertEqual(captured_position["ord_id"], "ord-live-2")
        self.assertEqual(captured_position["entry_price"], Decimal("2315.11"))
        self.assertEqual(captured_position["size"], Decimal("0.01"))
        self.assertTrue(any("旧挂单在撤单前已成交，转入持仓监控" in message for message in messages))

    def test_resume_dynamic_exchange_pending_order_logs_tracking_price_after_takeover_reentry(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        next_candles = self._make_candles([str(2000 + index) for index in range(81)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._stopped = True
                return True

        stop_stub = _StopStub()
        class _HistoryClient:
            @staticmethod
            def get_positions_history(credentials, *, environment: str, inst_types: tuple[str, ...], limit: int):  # noqa: ANN001,ARG004
                return []

        engine = StrategyEngine(
            _HistoryClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 鍔ㄦ€佸鎵?澶氬ご",
            session_id="S01",
        )
        engine._stop_event = stop_stub  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-old",
            state="live",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=None,
            size=Decimal("0.01"),
            filled_size=Decimal("0"),
            raw={},
        )
        engine._get_candles_with_retry = lambda *args, **kwargs: next_candles  # type: ignore[assignment]
        engine._cancel_active_order = lambda *args, **kwargs: CancelActiveOrderResult("canceled")  # type: ignore[assignment]
        engine._evaluate_dynamic_signal_decision = lambda *args, **kwargs: SignalDecision(  # type: ignore[assignment]
            signal="long",
            reason="瓒嬪娍鎴愮珛",
            candle_ts=next_candles[-1].ts,
            entry_reference=Decimal("2310.5"),
            atr_value=Decimal("10"),
            ema_value=Decimal("2315"),
        )
        engine._submit_order_with_recovery = lambda *args, **kwargs: OkxOrderResult(  # type: ignore[assignment]
            ord_id="ord-new",
            cl_ord_id="cl-new",
            s_code="0",
            s_msg="accepted",
            raw={},
        )
        engine._next_client_order_id = lambda *, role: f"{role}-generated"  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            take_profit_mode="fixed",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-old",
            cl_ord_id="cl-old",
            candle_ts=next_candles[-2].ts,
            entry_reference=Decimal("2300"),
            stop_loss=Decimal("2280"),
            take_profit=Decimal("2340"),
            stop_loss_algo_cl_ord_id=None,
            size=Decimal("0.01"),
            side="buy",
            signal="long",
        )

        engine._resume_dynamic_exchange_pending_order_loop(
            None,  # type: ignore[arg-type]
            config,
            instrument,
            active_order=active_order,
        )

        tracked_messages = [message for message in messages if "clOrdId=cl-new" in message]
        self.assertTrue(tracked_messages)
        self.assertTrue(any("2310.5" in message for message in tracked_messages))
        self.assertEqual(waits, [10])

    def test_resume_dynamic_exchange_pending_order_loop_hands_off_partial_fill(self) -> None:
        messages: list[str] = []
        handled: dict[str, object] = {}
        resume_calls: list[bool] = []

        class _StopStub:
            def is_set(self) -> bool:
                return False

            def wait(self, _timeout: float) -> bool:
                return False

        engine = StrategyEngine(
            _HistoryClient(),
            messages.append,
            strategy_name="EMA 鍔ㄦ€佸鎵樺仛澶?",
            session_id="S-partial-resume",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-partial",
            state="partially_filled",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=Decimal("2299"),
            size=Decimal("0.02"),
            filled_size=Decimal("0.01"),
            raw={},
        )
        engine._handle_partial_dynamic_entry = lambda *args, **kwargs: handled.update(  # type: ignore[assignment]
            {
                "status": kwargs["status"],
                "dynamic_stop_only": kwargs["dynamic_stop_only"],
            }
        ) or True
        engine.resume_automatic_trade_management = lambda: resume_calls.append(True)  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            take_profit_mode="dynamic",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-partial",
            cl_ord_id="cl-partial",
            candle_ts=60_000,
            entry_reference=Decimal("2300"),
            stop_loss=Decimal("2280"),
            take_profit=Decimal("2340"),
            stop_loss_algo_cl_ord_id=None,
            size=Decimal("0.02"),
            side="buy",
            signal="long",
        )

        engine._resume_dynamic_exchange_pending_order_loop(
            None,  # type: ignore[arg-type]
            config,
            instrument,
            active_order=active_order,
        )

        self.assertIsInstance(handled.get("status"), OkxOrderStatus)
        self.assertEqual(handled["status"].state, "partially_filled")
        self.assertTrue(handled["dynamic_stop_only"])
        self.assertEqual(resume_calls, [True])

    def test_resume_dynamic_exchange_pending_order_loop_recreates_missing_dynamic_stop_algo(self) -> None:
        messages: list[str] = []
        resume_calls: list[bool] = []
        submit_calls: list[dict[str, object]] = []
        managed: dict[str, object] = {}

        class _StopStub:
            def is_set(self) -> bool:
                return False

            def wait(self, _timeout: float) -> bool:
                return False

        class _StubClient:
            @staticmethod
            def place_stop_loss_algo_order(
                credentials,
                config,
                *,
                inst_id: str,
                side: str,
                size: Decimal,
                pos_side: str | None,
                stop_loss_trigger_price: Decimal,
                algo_cl_ord_id: str | None = None,
            ) -> OkxOrderResult:
                submit_calls.append(
                    {
                        "inst_id": inst_id,
                        "side": side,
                        "size": size,
                        "pos_side": pos_side,
                        "stop_loss_trigger_price": stop_loss_trigger_price,
                        "algo_cl_ord_id": algo_cl_ord_id,
                    }
                )
                return OkxOrderResult(
                    ord_id="algo-restored",
                    cl_ord_id=algo_cl_ord_id,
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                )

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S-resume-stop-restore",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._next_client_order_id = lambda *, role: "slg-restored"  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-filled",
            state="filled",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=Decimal("2299"),
            size=Decimal("0.02"),
            filled_size=Decimal("0.02"),
            raw={},
        )
        engine._find_latest_pending_stop_algo_order = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._manage_filled_dynamic_entry = lambda *args, **kwargs: managed.update(kwargs)  # type: ignore[assignment]
        engine.resume_automatic_trade_management = lambda: resume_calls.append(True)  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            take_profit_mode="dynamic",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-filled",
            cl_ord_id="cl-filled",
            candle_ts=60_000,
            entry_reference=Decimal("2300"),
            stop_loss=Decimal("2280"),
            take_profit=Decimal("2340"),
            stop_loss_algo_cl_ord_id=None,
            size=Decimal("0.02"),
            side="buy",
            signal="long",
            stop_loss_algo_id=None,
        )

        engine._resume_dynamic_exchange_pending_order_loop(
            None,  # type: ignore[arg-type]
            config,
            instrument,
            active_order=active_order,
        )

        self.assertEqual(len(submit_calls), 1)
        self.assertEqual(submit_calls[0]["inst_id"], "ETH-USDT-SWAP")
        self.assertEqual(submit_calls[0]["side"], "sell")
        self.assertEqual(submit_calls[0]["size"], Decimal("0.02"))
        self.assertEqual(submit_calls[0]["pos_side"], "long")
        self.assertEqual(submit_calls[0]["stop_loss_trigger_price"], Decimal("2280"))
        self.assertEqual(submit_calls[0]["algo_cl_ord_id"], "slg-restored")
        self.assertEqual(managed["active_order"].stop_loss_algo_id, "algo-restored")
        self.assertEqual(managed["active_order"].stop_loss_algo_cl_ord_id, "slg-restored")
        self.assertTrue(any("已补挂新的初始止损" in message for message in messages))
        self.assertEqual(resume_calls, [True])

    def test_dynamic_exchange_strategy_trader_virtual_mode_skips_exchange_stop_and_uses_virtual_monitor(self) -> None:
        messages: list[str] = []
        submit_calls = {"count": 0}
        place_limit_kwargs: dict[str, object] = {}
        captured_monitor: dict[str, object] = {}
        candles = self._make_candles([str(2000 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:  # noqa: ARG002
                return self._stopped

        class _StubClient:
            def get_trigger_price(self, *args, **kwargs):  # noqa: ANN002,ANN003
                return Decimal("2300")

            def place_limit_order(
                self,
                credentials,
                config,
                plan,
                *,
                cl_ord_id=None,
                include_take_profit=True,
                stop_loss_algo_cl_ord_id=None,
                include_attached_protection=True,
            ):  # noqa: ANN001
                place_limit_kwargs["cl_ord_id"] = cl_ord_id
                place_limit_kwargs["include_take_profit"] = include_take_profit
                place_limit_kwargs["stop_loss_algo_cl_ord_id"] = stop_loss_algo_cl_ord_id
                place_limit_kwargs["include_attached_protection"] = include_attached_protection
                return OkxOrderResult(
                    ord_id="ord-virtual-1",
                    cl_ord_id=cl_ord_id,
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                )

        stop_stub = _StopStub()
        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = stop_stub  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]

        def _fake_submit(*_args, submit_fn, **_kwargs):  # noqa: ANN001
            submit_calls["count"] += 1
            return submit_fn()

        def _fake_virtual_monitor(
            *_args,
            trade_instrument: Instrument,
            position: FilledPosition,
            initial_stop_loss: Decimal,
            take_profit: Decimal,
            dynamic_take_profit_enabled: bool,
            **_kwargs,
        ) -> None:  # noqa: ANN001
            captured_monitor["inst_id"] = trade_instrument.inst_id
            captured_monitor["ord_id"] = position.ord_id
            captured_monitor["entry_price"] = position.entry_price
            captured_monitor["initial_stop_loss"] = initial_stop_loss
            captured_monitor["take_profit"] = take_profit
            captured_monitor["dynamic_take_profit_enabled"] = dynamic_take_profit_enabled
            stop_stub._stopped = True

        engine._submit_order_with_recovery = _fake_submit  # type: ignore[assignment]
        engine._monitor_trader_virtual_position = _fake_virtual_monitor  # type: ignore[assignment]
        engine._monitor_exchange_dynamic_stop = lambda *args, **kwargs: self.fail("should not use OKX dynamic stop")  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-virtual-1",
            state="filled",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=Decimal("2299"),
            size=Decimal("0.01"),
            filled_size=Decimal("0.01"),
            raw={},
        )

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            max_entries_per_trend=1,
            take_profit_mode="dynamic",
            trader_virtual_stop_loss=True,
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="long",
                reason="趋势成立",
                candle_ts=_candles[-1].ts,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 1)
        self.assertFalse(place_limit_kwargs["include_attached_protection"])
        self.assertFalse(place_limit_kwargs["include_take_profit"])
        self.assertIsNone(place_limit_kwargs["stop_loss_algo_cl_ord_id"])
        self.assertEqual(captured_monitor["inst_id"], "ETH-USDT-SWAP")
        self.assertEqual(captured_monitor["ord_id"], "ord-virtual-1")
        self.assertEqual(captured_monitor["entry_price"], Decimal("2299"))
        self.assertEqual(captured_monitor["initial_stop_loss"], Decimal("2280"))
        self.assertEqual(captured_monitor["take_profit"], Decimal("2340"))
        self.assertTrue(captured_monitor["dynamic_take_profit_enabled"])
        self.assertTrue(any("交易员虚拟止损只记触发" in message for message in messages))

    def test_dynamic_limit_entry_abandons_order_after_51051_reject(self) -> None:
        messages: list[str] = []
        place_limit_calls: list[dict[str, object]] = []
        next_ids = iter(("entry-1", "slg-1"))

        class _StubClient:
            @staticmethod
            def place_limit_order(
                credentials,
                config,
                plan,
                *,
                cl_ord_id=None,
                include_take_profit=True,
                stop_loss_algo_cl_ord_id=None,
                include_attached_protection=True,
            ):  # noqa: ANN001
                place_limit_calls.append(
                    {
                        "cl_ord_id": cl_ord_id,
                        "include_take_profit": include_take_profit,
                        "stop_loss_algo_cl_ord_id": stop_loss_algo_cl_ord_id,
                        "include_attached_protection": include_attached_protection,
                    }
                )
                if include_attached_protection:
                    raise OkxApiError("操作全部失败 | 止损价格应低于开仓价格 | sCode=51051", code="1")
                return OkxOrderResult(
                    ord_id="ord-limit-1",
                    cl_ord_id=cl_ord_id,
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                )

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S01",
        )
        engine._next_client_order_id = lambda *, role: next(next_ids)  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            take_profit_mode="dynamic",
        )
        plan = OrderPlan(
            inst_id="ETH-USDT-SWAP",
            side="buy",
            pos_side="long",
            size=Decimal("0.01"),
            take_profit=Decimal("2340"),
            stop_loss=Decimal("2280"),
            entry_reference=Decimal("2300"),
            atr_value=Decimal("10"),
            signal="long",
            candle_ts=1,
            tp_sl_inst_id="ETH-USDT-SWAP",
            tp_sl_mode="exchange",
        )

        result = engine._submit_dynamic_limit_entry_order(
            None,  # type: ignore[arg-type]
            config,
            trade_instrument=Instrument("ETH-USDT-SWAP", "SWAP", Decimal("0.1"), Decimal("0.01"), Decimal("0.01"), "live"),
            plan=plan,
            dynamic_stop_only=True,
            trader_virtual_stop_loss_enabled=False,
        )

        self.assertIsNone(result)
        self.assertEqual(len(place_limit_calls), 1)
        self.assertTrue(place_limit_calls[0]["include_attached_protection"])
        self.assertEqual(place_limit_calls[0]["stop_loss_algo_cl_ord_id"], "slg-1")
        self.assertTrue(any("附带止损被拒" in message and "本次开仓已放弃" in message for message in messages))

    def test_dynamic_limit_price_band_rejection_skips_current_candle(self) -> None:
        messages: list[str] = []

        class _StubClient:
            @staticmethod
            def place_limit_order(*_args, **_kwargs):  # noqa: ANN002, ANN003
                raise OkxApiError(
                    "操作全部失败 | 委托价格不在限价范围内 (最高买入价：0.09959，最低卖出价：0.0976)",
                    code="51006",
                )

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S01",
        )
        engine._next_client_order_id = lambda *, role: f"{role}-1"  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="DOGE-USDT-SWAP",
            bar="1H",
            ema_period=5,
            trend_ema_period=13,
            atr_period=10,
            atr_stop_multiplier=Decimal("1"),
            atr_take_multiplier=Decimal("1"),
            order_size=Decimal("1.38"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="live",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            take_profit_mode="dynamic",
        )
        plan = OrderPlan(
            inst_id="DOGE-USDT-SWAP",
            side="buy",
            pos_side="long",
            size=Decimal("1.38"),
            take_profit=Decimal("0.103"),
            stop_loss=Decimal("0.09723"),
            entry_reference=Decimal("0.10012"),
            atr_value=Decimal("0.00289"),
            signal="long",
            candle_ts=1,
            tp_sl_inst_id="DOGE-USDT-SWAP",
            tp_sl_mode="exchange",
        )

        result = engine._submit_dynamic_limit_entry_order(
            None,  # type: ignore[arg-type]
            config,
            trade_instrument=Instrument("DOGE-USDT-SWAP", "SWAP", Decimal("0.00001"), Decimal("1"), Decimal("1"), "live"),
            plan=plan,
            dynamic_stop_only=True,
            trader_virtual_stop_loss_enabled=False,
        )

        self.assertIsNone(result)
        self.assertTrue(any("超出 OKX 限价范围" in message for message in messages))
        self.assertTrue(any("等待下一根 K 线重新计算" in message for message in messages))

    def test_manage_filled_dynamic_entry_submits_stop_loss_algo_after_plain_limit_fill(self) -> None:
        messages: list[str] = []
        captured_algo: dict[str, object] = {}
        captured_monitor: dict[str, object] = {}

        class _StubClient:
            @staticmethod
            def place_stop_loss_algo_order(
                credentials,
                config,
                *,
                inst_id: str,
                side: str,
                size: Decimal,
                pos_side: str | None,
                stop_loss_trigger_price: Decimal,
                algo_cl_ord_id: str | None = None,
            ) -> OkxOrderResult:
                captured_algo["inst_id"] = inst_id
                captured_algo["side"] = side
                captured_algo["size"] = size
                captured_algo["pos_side"] = pos_side
                captured_algo["stop_loss_trigger_price"] = stop_loss_trigger_price
                captured_algo["algo_cl_ord_id"] = algo_cl_ord_id
                return OkxOrderResult(
                    ord_id="algo-1",
                    cl_ord_id=algo_cl_ord_id,
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                )

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S01",
        )
        engine._next_client_order_id = lambda *, role: "slg-after-fill"  # type: ignore[assignment]
        engine._notify_trade_fill = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._monitor_exchange_dynamic_stop = lambda *args, **kwargs: captured_monitor.update(kwargs)  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            take_profit_mode="dynamic",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-limit-1",
            cl_ord_id="entry-1",
            candle_ts=1,
            entry_reference=Decimal("2300"),
            stop_loss=Decimal("2280"),
            take_profit=Decimal("2340"),
            stop_loss_algo_cl_ord_id=None,
            size=Decimal("0.01"),
            side="buy",
            signal="long",
            stop_loss_algo_id=None,
        )
        status = OkxOrderStatus(
            ord_id="ord-limit-1",
            state="filled",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=Decimal("2299"),
            size=Decimal("0.01"),
            filled_size=Decimal("0.01"),
            raw={},
        )

        engine._manage_filled_dynamic_entry(
            None,  # type: ignore[arg-type]
            config,
            trade_instrument=instrument,
            active_order=active_order,
            status=status,
            newest_ts=1,
            dynamic_stop_only=True,
        )

        self.assertEqual(captured_algo["inst_id"], "ETH-USDT-SWAP")
        self.assertEqual(captured_algo["side"], "sell")
        self.assertEqual(captured_algo["size"], Decimal("0.01"))
        self.assertEqual(captured_algo["pos_side"], "long")
        self.assertEqual(captured_algo["stop_loss_trigger_price"], Decimal("2280"))
        self.assertEqual(captured_algo["algo_cl_ord_id"], "slg-after-fill")
        self.assertEqual(captured_monitor["stop_loss_algo_id"], "algo-1")
        self.assertEqual(captured_monitor["stop_loss_algo_cl_ord_id"], "slg-after-fill")
        self.assertTrue(any("初始 OKX 止损已补挂" in message for message in messages))

    def test_handle_partial_dynamic_entry_cancels_remaining_and_manages_partial_position(self) -> None:
        messages: list[str] = []
        notifications: list[dict[str, object]] = []
        captured_monitor: dict[str, object] = {}

        engine = StrategyEngine(
            _HistoryClient(),
            messages.append,
            strategy_name="EMA 鍔ㄦ€佸鎵樺仛澶?",
            session_id="S-partial-manage",
        )
        engine._notify_trade_fill = lambda *args, **kwargs: notifications.append(kwargs)  # type: ignore[assignment]
        engine._cancel_active_order = lambda *args, **kwargs: CancelActiveOrderResult(  # type: ignore[assignment]
            "canceled",
            OkxOrderStatus(
                ord_id="ord-partial",
                state="canceled",
                side="buy",
                ord_type="limit",
                price=Decimal("2300"),
                avg_price=Decimal("2299"),
                size=Decimal("0.02"),
                filled_size=Decimal("0.01"),
                raw={},
            ),
        )
        engine._find_pending_entry_order = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._monitor_exchange_managed_position_until_closed = lambda *args, **kwargs: captured_monitor.update(kwargs)  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            take_profit_mode="fixed",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-partial",
            cl_ord_id="cl-partial",
            candle_ts=60_000,
            entry_reference=Decimal("2300"),
            stop_loss=Decimal("2280"),
            take_profit=Decimal("2340"),
            stop_loss_algo_cl_ord_id=None,
            size=Decimal("0.02"),
            side="buy",
            signal="long",
        )
        status = OkxOrderStatus(
            ord_id="ord-partial",
            state="partially_filled",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=Decimal("2299"),
            size=Decimal("0.02"),
            filled_size=Decimal("0.01"),
            raw={},
        )

        managed = engine._handle_partial_dynamic_entry(
            None,  # type: ignore[arg-type]
            config,
            trade_instrument=instrument,
            active_order=active_order,
            status=status,
            newest_ts=60_000,
            dynamic_stop_only=False,
        )

        self.assertTrue(managed)
        self.assertEqual(len(notifications), 1)
        self.assertEqual(captured_monitor["position"].size, Decimal("0.01"))
        self.assertEqual(captured_monitor["position"].entry_price, Decimal("2299"))
        self.assertTrue(any("ord-partial" in message for message in messages))

    def test_dynamic_exchange_strategy_logs_no_signal_only_once_per_candle(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        evaluate_calls = 0
        candles = self._make_candles([str(2000 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False
                self._wait_calls = 0

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._wait_calls += 1
                if self._wait_calls >= 2:
                    self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            nonlocal evaluate_calls
            evaluate_calls += 1
            return SignalDecision(
                signal=None,
                reason="EMA21 仍在 EMA55 下方，当前不是有效多头趋势。",
                candle_ts=_candles[-1].ts,
                entry_reference=None,
                atr_value=Decimal("10"),
                ema_value=Decimal("2000"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(evaluate_calls, 1)
        self.assertEqual(sum("当前无法生成挂单" in message for message in messages), 1)
        self.assertEqual(waits, [60.0, 60.0])

    def test_dynamic_exchange_strategy_accepts_fixed_size_without_risk_amount(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        submit_calls = {"count": 0}
        candles = self._make_candles([str(2000 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False
                self._wait_calls = 0

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._wait_calls += 1
                if self._wait_calls >= 2:
                    self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2305")  # type: ignore[assignment]
        engine._monitor_exchange_managed_position_until_closed = lambda *args, **kwargs: None  # type: ignore[assignment]

        def _fake_submit(*_args, **_kwargs) -> OkxOrderResult:  # noqa: ANN001
            submit_calls["count"] += 1
            return OkxOrderResult(
                ord_id="ord-live-fixed-1",
                cl_ord_id="cl-live-fixed-1",
                s_code="0",
                s_msg="accepted",
                raw={},
            )

        engine._submit_order_with_recovery = _fake_submit  # type: ignore[assignment]
        engine._get_order_with_retry = lambda *args, **kwargs: OkxOrderStatus(  # type: ignore[assignment]
            ord_id="ord-live-fixed-1",
            state="filled",
            side="buy",
            ord_type="limit",
            price=Decimal("2300"),
            avg_price=Decimal("2299"),
            size=Decimal("0.01"),
            filled_size=Decimal("0.01"),
            raw={},
        )

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            risk_amount=None,
            max_entries_per_trend=1,
            take_profit_mode="fixed",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="long",
                reason="趋势成立",
                candle_ts=_candles[-1].ts,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertEqual(submit_calls["count"], 1)
        self.assertTrue(any("固定数量=0.01" in message for message in messages))

    def test_dynamic_exchange_strategy_skips_below_min_contract_without_stopping(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        candles = self._make_candles([str(600 + index) for index in range(260)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False
                self._wait_calls = 0

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._wait_calls += 1
                if self._wait_calls >= 1:
                    self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA ??????",
            session_id="S11",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="BNB-USDT-SWAP",
            bar="5m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_SHORT_ID,
            poll_seconds=10,
            risk_amount=Decimal("0.2"),
            max_entries_per_trend=1,
        )
        instrument = Instrument(
            inst_id="BNB-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
            settle_ccy="USDT",
            ct_val=Decimal("0.01"),
            ct_mult=Decimal("1"),
            ct_val_ccy="BNB",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            return SignalDecision(
                signal="short",
                reason="趋势成立",
                candle_ts=_candles[-1].ts,
                entry_reference=Decimal("650"),
                atr_value=Decimal("25"),
                ema_value=Decimal("648"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_exchange_strategy(None, config, instrument)  # type: ignore[arg-type]

        self.assertTrue(any("当前无法生成挂单" in message for message in messages))
        self.assertTrue(any("小于最小下单量 1张（折合0.01 BNB）" in message for message in messages))
        self.assertFalse(any("策略停止" in message for message in messages))
        self.assertEqual(len(waits), 1)

    def test_dynamic_local_strategy_v2_logs_no_signal_only_once_per_candle(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        evaluate_calls = 0
        candles = self._make_candles([str(2000 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False
                self._wait_calls = 0

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._wait_calls += 1
                if self._wait_calls >= 2:
                    self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_local_mode_summary = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            max_entries_per_trend=1,
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            nonlocal evaluate_calls
            evaluate_calls += 1
            return SignalDecision(
                signal=None,
                reason="EMA21 仍在 EMA55 下方，当前不是有效多头趋势。",
                candle_ts=_candles[-1].ts,
                entry_reference=None,
                atr_value=Decimal("10"),
                ema_value=Decimal("2000"),
            )

        with patch("okx_quant.engine.time.time", return_value=1000.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_local_strategy_v2(
                None,  # type: ignore[arg-type]
                config,
                instrument,
                instrument,
            )

        self.assertEqual(evaluate_calls, 1)
        self.assertEqual(sum("当前无法生成动态开仓价" in message for message in messages), 1)
        self.assertEqual(waits, [60.0, 60.0])

    def test_dynamic_local_strategy_v2_waits_next_candle_before_second_entry_in_same_wave(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        evaluate_calls = 0
        open_calls = {"count": 0}
        candles = self._make_candles([str(2000 + index) for index in range(80)])

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False
                self._wait_calls = 0

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._wait_calls += 1
                if self._wait_calls >= 2:
                    self._stopped = True
                return self._stopped

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._log_strategy_start = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_local_mode_summary = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._log_hourly_debug = lambda *args, **kwargs: None  # type: ignore[assignment]
        engine._get_candles_with_retry = lambda *args, **kwargs: candles  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *args, **kwargs: Decimal("2299")  # type: ignore[assignment]
        engine._build_local_protection_plan = lambda *args, **kwargs: object()  # type: ignore[assignment]
        engine._monitor_local_exit_v2 = lambda *args, **kwargs: None  # type: ignore[assignment]

        def _fake_open_local_position(*_args, **_kwargs) -> FilledPosition:  # noqa: ANN001
            open_calls["count"] += 1
            return FilledPosition(
                ord_id="ord-local-1",
                cl_ord_id="cl-local-1",
                inst_id="ETH-USDT-SWAP",
                side="buy",
                close_side="sell",
                pos_side="long",
                size=Decimal("0.01"),
                entry_price=Decimal("2300"),
                entry_ts=1_000,
            )

        engine._open_local_position = _fake_open_local_position  # type: ignore[assignment]

        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            risk_amount=Decimal("10"),
            max_entries_per_trend=2,
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        def _fake_evaluate(_strategy, _candles, _config, **_kw):  # noqa: ANN001
            nonlocal evaluate_calls
            evaluate_calls += 1
            return SignalDecision(
                signal="long",
                reason="趋势成立",
                candle_ts=_candles[-1].ts,
                entry_reference=Decimal("2300"),
                atr_value=Decimal("10"),
                ema_value=Decimal("2310"),
            )

        with patch("okx_quant.engine.time.time", return_value=0.0), patch(
            "okx_quant.engine.EmaDynamicOrderStrategy.evaluate",
            new=_fake_evaluate,
        ):
            engine._run_dynamic_local_strategy_v2(
                None,  # type: ignore[arg-type]
                config,
                instrument,
                instrument,
            )

        self.assertEqual(open_calls["count"], 1)
        self.assertEqual(evaluate_calls, 1)
        self.assertEqual(waits, [60.0, 60.0])

    def test_okx_read_retry_recovers_from_transient_error(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]

        attempts = {"count": 0}

        def _flaky_read() -> str:
            attempts["count"] += 1
            if attempts["count"] < 3:
                raise OkxApiError("SSL handshake timed out")
            return "ok"

        result = engine._call_okx_read_with_retry("读取订单状态", _flaky_read)

        self.assertEqual(result, "ok")
        self.assertEqual(attempts["count"], 3)
        self.assertEqual(waits, [1.0, 2.0])
        self.assertTrue(any("OKX 读取异常，进入重试" in message for message in messages))
        self.assertTrue(any("OKX 读取已恢复" in message for message in messages))

    def test_okx_read_retry_recovers_from_raw_timeout_error(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]

        attempts = {"count": 0}

        def _flaky_read() -> str:
            attempts["count"] += 1
            if attempts["count"] < 3:
                raise TimeoutError("The read operation timed out")
            return "ok"

        result = engine._call_okx_read_with_retry("读取触发价格", _flaky_read)

        self.assertEqual(result, "ok")
        self.assertEqual(attempts["count"], 3)
        self.assertEqual(waits, [1.0, 2.0])
        self.assertEqual(len(messages), 2)
        self.assertTrue(any("进入重试" in message for message in messages))
        self.assertTrue(any("OKX 读取已恢复" in message for message in messages))

    def test_okx_read_retry_recovers_from_remote_end_closed_connection(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]

        attempts = {"count": 0}

        def _flaky_read() -> str:
            attempts["count"] += 1
            if attempts["count"] < 3:
                raise http.client.RemoteDisconnected("Remote end closed connection without response")
            return "ok"

        result = engine._call_okx_read_with_retry("读取触发价格", _flaky_read)

        self.assertEqual(result, "ok")
        self.assertEqual(attempts["count"], 3)
        self.assertEqual(waits, [1.0, 2.0])
        self.assertEqual(len(messages), 2)

    def test_okx_read_retry_does_not_retry_non_transient_error(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]

        with self.assertRaises(OkxApiError):
            engine._call_okx_read_with_retry(
                "读取订单状态",
                lambda: (_ for _ in ()).throw(OkxApiError("参数错误", code="51000")),
            )

        self.assertEqual(waits, [])
        self.assertTrue(any("OKX 读取失败" in message for message in messages))

    def test_okx_read_retry_final_failure_logs_total_attempts(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        with patch.dict(
            os.environ,
            {
                "QQOKX_READ_RETRY_ATTEMPTS": "2",
                "QQOKX_READ_RETRY_BASE_DELAY_SECONDS": "0.1",
            },
            clear=False,
        ):
            engine = StrategyEngine(
                None,  # type: ignore[arg-type]
                messages.append,
                strategy_name="EMA 动态委托-多头",
                session_id="S01",
            )
            engine._stop_event = _StopStub()  # type: ignore[assignment]

            with self.assertRaises(OkxApiError):
                engine._call_okx_read_with_retry(
                    "读取测试",
                    lambda: (_ for _ in ()).throw(OkxApiError("网络错误：SSL handshake timed out")),
                )

        self.assertTrue(any("OKX 读取异常，进入重试" in message for message in messages))
        self.assertTrue(any("共2次尝试仍失败" in message for message in messages))
        self.assertFalse(any("OKX 读取已恢复" in message for message in messages))
        self.assertEqual(waits, [0.1])

    def test_log_hourly_debug_retries_transient_okx_errors(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        candles = self._make_candles([str(100 + index) for index in range(80)])

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        class _StubClient:
            def __init__(self) -> None:
                self.calls = 0

            def get_candles(self, inst_id: str, bar: str, *, limit: int):  # noqa: ANN001
                self.calls += 1
                if self.calls < 3:
                    raise OkxApiError("SSL handshake timed out")
                return candles[-limit:]

        client = _StubClient()
        engine = StrategyEngine(
            client,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]

        engine._log_hourly_debug(
            "ETH-USDT-SWAP",
            21,
            current_bar="1H",
            trend_ema_period=55,
            entry_reference_ema_period=55,
        )

        self.assertEqual(client.calls, 3)
        self.assertEqual(waits, [1.0, 2.0])
        self.assertTrue(any("OKX 读取异常，进入重试" in message for message in messages))
        self.assertTrue(any("OKX 读取已恢复" in message for message in messages))
        self.assertTrue(any("1H调试 | ETH-USDT-SWAP" in message for message in messages))
        self.assertFalse(any("1H调试值获取失败" in message for message in messages))

    def test_log_hourly_debug_skips_reference_logs_for_non_1h_bar(self) -> None:
        messages: list[str] = []

        class _StubClient:
            def __init__(self) -> None:
                self.calls = 0

            def get_candles(self, inst_id: str, bar: str, *, limit: int):  # noqa: ANN001
                self.calls += 1
                raise AssertionError("non-1H bar should not fetch hourly debug candles")

        client = _StubClient()
        engine = StrategyEngine(
            client,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S01",
        )

        engine._log_hourly_debug(
            "ETH-USDT-SWAP",
            21,
            current_bar="1m",
            trend_ema_period=55,
            entry_reference_ema_period=55,
        )

        self.assertEqual(client.calls, 0)
        self.assertEqual(messages, [])

    def test_exchange_dynamic_stop_monitor_keeps_running_after_transient_read_failures(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
        )
        position = FilledPosition(
            ord_id="ord-1",
            cl_ord_id="cl-1",
            inst_id="BTC-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side="long",
            size=Decimal("0.01"),
            entry_price=Decimal("75000"),
            entry_ts=0,
        )
        class _HistoryClient:
            @staticmethod
            def get_positions_history(credentials, *, environment: str, inst_types: tuple[str, ...], limit: int):  # noqa: ANN001,ARG004
                return []

        engine = StrategyEngine(
            _HistoryClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]

        attempts = {"count": 0}

        def _find_position(*_args, **_kwargs):  # noqa: ANN001
            attempts["count"] += 1
            if attempts["count"] <= 2:
                raise OkxApiError("The read operation timed out")
            return None

        engine._find_managed_position = _find_position  # type: ignore[method-assign]
        engine._notify_exchange_dynamic_stop_close = lambda *args, **kwargs: None  # type: ignore[assignment]

        engine._monitor_exchange_dynamic_stop(
            None,  # type: ignore[arg-type]
            config,
            trade_instrument=instrument,
            position=position,
            initial_stop_loss=Decimal("73000"),
            stop_loss_algo_cl_ord_id="algo-1",
        )

        self.assertEqual(attempts["count"], 3)
        self.assertEqual(waits, [max(config.poll_seconds, 1.0), max(config.poll_seconds, 1.0)])
        self.assertTrue(any("The read operation timed out" in message and "/6" in message for message in messages))
        self.assertFalse(any("策略停止" in message for message in messages))

    def test_trader_virtual_position_monitor_logs_loss_trigger_without_closing(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        close_reasons: list[str] = []

        class _StopStub:
            def __init__(self) -> None:
                self._stopped = False

            def is_set(self) -> bool:
                return self._stopped

            def wait(self, timeout: float) -> bool:
                waits.append(timeout)
                self._stopped = True
                return True

        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
        )
        position = FilledPosition(
            ord_id="ord-trader-1",
            cl_ord_id="cl-trader-1",
            inst_id="ETH-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side="long",
            size=Decimal("0.01"),
            entry_price=Decimal("100"),
            entry_ts=0,
        )
        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._find_managed_position = lambda *_args, **_kwargs: object()  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *_args, **_kwargs: Decimal("89")  # type: ignore[assignment]

        def _fake_close_position(*args, **kwargs):  # noqa: ANN001
            close_reasons.append(str(kwargs.get("reason") or args[4]))

        engine._close_position = _fake_close_position  # type: ignore[assignment]

        engine._monitor_trader_virtual_position(
            None,  # type: ignore[arg-type]
            config,
            trade_instrument=instrument,
            position=position,
            initial_stop_loss=Decimal("90"),
            take_profit=Decimal("140"),
            dynamic_take_profit_enabled=False,
        )

        self.assertEqual(close_reasons, [])
        self.assertEqual(waits, [config.poll_seconds])
        self.assertTrue(any("交易员虚拟止损已触发（不平仓）" in message for message in messages))

    def test_trader_virtual_position_monitor_closes_when_dynamic_protection_is_hit(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        close_reasons: list[str] = []
        prices = iter([Decimal("120"), Decimal("100")])

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10,
            dynamic_two_r_break_even=True,
            dynamic_fee_offset_enabled=False,
        )
        position = FilledPosition(
            ord_id="ord-trader-2",
            cl_ord_id="cl-trader-2",
            inst_id="ETH-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side="long",
            size=Decimal("0.01"),
            entry_price=Decimal("100"),
            entry_ts=0,
        )
        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._find_managed_position = lambda *_args, **_kwargs: object()  # type: ignore[assignment]
        engine._get_trigger_price_with_retry = lambda *_args, **_kwargs: next(prices)  # type: ignore[assignment]

        def _fake_close_position(*args, **kwargs):  # noqa: ANN001
            close_reasons.append(str(kwargs.get("reason") or args[4]))

        engine._close_position = _fake_close_position  # type: ignore[assignment]

        with patch("okx_quant.engine.time.time", side_effect=[0.0, 60.0]):
            engine._monitor_trader_virtual_position(
                None,  # type: ignore[arg-type]
                config,
                trade_instrument=instrument,
                position=position,
                initial_stop_loss=Decimal("90"),
                take_profit=Decimal("140"),
                dynamic_take_profit_enabled=True,
            )

        self.assertEqual(close_reasons, ["动态止盈"])
        self.assertEqual(waits, [config.poll_seconds])
        self.assertTrue(any("交易员动态止盈保护价已上移" in message for message in messages))
        self.assertTrue(any("交易员动态止盈保护价触发" in message for message in messages))

    def test_exchange_dynamic_stop_monitor_stops_after_consecutive_read_failures(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
        )
        position = FilledPosition(
            ord_id="ord-1",
            cl_ord_id="cl-1",
            inst_id="BTC-USDT-SWAP",
            side="buy",
            close_side="sell",
            pos_side="long",
            size=Decimal("0.01"),
            entry_price=Decimal("75000"),
            entry_ts=0,
        )
        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        engine._find_managed_position = (  # type: ignore[method-assign]
            lambda *_args, **_kwargs: (_ for _ in ()).throw(OkxApiError("The read operation timed out"))
        )

        with self.assertRaises(RuntimeError) as ctx:
            engine._monitor_exchange_dynamic_stop(
                None,  # type: ignore[arg-type]
                config,
                trade_instrument=instrument,
                position=position,
                initial_stop_loss=Decimal("73000"),
                stop_loss_algo_cl_ord_id="algo-1",
            )

        self.assertIn("The read operation timed out", str(ctx.exception))
        self.assertIn(str(OKX_DYNAMIC_STOP_MONITOR_MAX_READ_FAILURES), str(ctx.exception))
        self.assertEqual(len(waits), OKX_DYNAMIC_STOP_MONITOR_MAX_READ_FAILURES - 1)
        self.assertEqual(
            sum("The read operation timed out" in message and "/6" in message for message in messages),
            OKX_DYNAMIC_STOP_MONITOR_MAX_READ_FAILURES - 1,
        )

    def test_place_entry_order_recovers_when_write_response_is_lost(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        class _StubClient:
            def __init__(self) -> None:
                self.place_calls = 0
                self.cl_ord_ids: list[str | None] = []

            def place_simple_order(self, credentials, config, *, inst_id: str, side: str, size: Decimal, ord_type: str, pos_side=None, price=None, cl_ord_id=None):  # noqa: ANN001,E501
                self.place_calls += 1
                self.cl_ord_ids.append(cl_ord_id)
                raise OkxApiError("SSL handshake timed out")

            def get_order(self, credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                return OkxOrderStatus(
                    ord_id="ord-recovered-1",
                    state="live",
                    side="buy",
                    ord_type="market",
                    price=Decimal("2300"),
                    avg_price=None,
                    size=Decimal("0.01"),
                    filled_size=Decimal("0"),
                    raw={"clOrdId": cl_ord_id},
                )

        client = _StubClient()
        engine = StrategyEngine(
            client,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        result = engine._place_entry_order(
            None,  # type: ignore[arg-type]
            config,
            instrument,
            "buy",
            Decimal("0.01"),
            "long",
        )

        self.assertEqual(result.ord_id, "ord-recovered-1")
        self.assertEqual(result.cl_ord_id, client.cl_ord_ids[0])
        self.assertEqual(client.place_calls, 1)
        self.assertEqual(waits, [])
        self.assertTrue(any("回查确认委托已落地" in message for message in messages))

    def test_place_entry_order_retries_with_same_client_order_id_after_reconcile_miss(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        class _StubClient:
            def __init__(self) -> None:
                self.place_calls = 0
                self.cl_ord_ids: list[str | None] = []

            def place_simple_order(self, credentials, config, *, inst_id: str, side: str, size: Decimal, ord_type: str, pos_side=None, price=None, cl_ord_id=None):  # noqa: ANN001,E501
                self.place_calls += 1
                self.cl_ord_ids.append(cl_ord_id)
                if self.place_calls == 1:
                    raise OkxApiError("SSL handshake timed out")
                return OkxOrderResult(
                    ord_id="ord-retry-1",
                    cl_ord_id=cl_ord_id,
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                )

            def get_order(self, credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                raise OkxApiError(f"OKX 未返回订单状态：{cl_ord_id}")

        client = _StubClient()
        engine = StrategyEngine(
            client,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        result = engine._place_entry_order(
            None,  # type: ignore[arg-type]
            config,
            instrument,
            "buy",
            Decimal("0.01"),
            "long",
        )

        self.assertEqual(result.ord_id, "ord-retry-1")
        self.assertEqual(client.place_calls, 2)
        self.assertEqual(client.cl_ord_ids[0], client.cl_ord_ids[1])
        self.assertEqual(waits, [1.0, 2.0])
        self.assertTrue(any("准备使用同一 clOrdId 补发一次" in message for message in messages))

    def test_sar_entry_does_not_resubmit_when_transient_result_is_unconfirmed(self) -> None:
        class _StubClient:
            def __init__(self) -> None:
                self.place_calls = 0
                self.cl_ord_ids: list[str | None] = []

            def place_simple_order(self, credentials, config, *, inst_id: str, side: str, size: Decimal, ord_type: str, pos_side=None, price=None, cl_ord_id=None):  # noqa: ANN001,E501
                self.place_calls += 1
                self.cl_ord_ids.append(cl_ord_id)
                raise OkxApiError("SSL handshake timed out")

        client = _StubClient()
        engine = StrategyEngine(
            client,  # type: ignore[arg-type]
            lambda _message: None,
            strategy_name="SAR 趋势反手 E/F",
            session_id="S01",
        )
        recovered_client_ids: list[str] = []

        def _not_found(_credentials, _config, *, inst_id: str, cl_ord_id: str, label: str):  # noqa: ANN001
            recovered_client_ids.append(cl_ord_id)
            return None

        engine._recover_submitted_order_result = _not_found  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_SAR_EF_ID,
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        with self.assertRaisesRegex(RuntimeError, "SAR 委托意图已保留并等待恢复"):
            engine._place_entry_order(
                None,  # type: ignore[arg-type]
                config,
                instrument,
                "buy",
                Decimal("0.01"),
                "long",
                cl_ord_id="sar-intent-001",
            )

        self.assertEqual(client.place_calls, 1)
        self.assertEqual(client.cl_ord_ids, ["sar-intent-001"])
        self.assertEqual(recovered_client_ids, ["sar-intent-001"])

    def test_place_entry_order_non_transient_rejection_shows_clear_reason(self) -> None:
        messages: list[str] = []

        class _StubClient:
            @staticmethod
            def place_simple_order(  # noqa: ANN001
                credentials,
                config,
                *,
                inst_id: str,
                side: str,
                size: Decimal,
                ord_type: str,
                pos_side=None,
                price=None,
                cl_ord_id=None,
            ):
                raise OkxApiError("操作全部失败")

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        with self.assertRaises(RuntimeError) as ctx:
            engine._place_entry_order(
                None,  # type: ignore[arg-type]
                config,
                instrument,
                "buy",
                Decimal("0.01"),
                "long",
                cl_ord_id="cl-test-0001",
            )

        detail = str(ctx.exception)
        self.assertIn("被交易所拒绝", detail)
        self.assertIn("clOrdId=cl-test-0001", detail)
        self.assertIn("常见原因", detail)

    def test_place_entry_order_non_transient_rejection_includes_okx_code(self) -> None:
        class _StubClient:
            @staticmethod
            def place_simple_order(  # noqa: ANN001
                credentials,
                config,
                *,
                inst_id: str,
                side: str,
                size: Decimal,
                ord_type: str,
                pos_side=None,
                price=None,
                cl_ord_id=None,
            ):
                raise OkxApiError("操作全部失败", code="51008")

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            lambda message: None,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        with self.assertRaises(RuntimeError) as ctx:
            engine._place_entry_order(
                None,  # type: ignore[arg-type]
                config,
                instrument,
                "buy",
                Decimal("0.01"),
                "long",
                cl_ord_id="cl-test-51008",
            )

        self.assertIn("code=51008", str(ctx.exception))

    def test_cancel_active_order_recovers_when_cancel_response_is_lost(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        class _StubClient:
            @staticmethod
            def cancel_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                raise OkxApiError("SSL handshake timed out")

            @staticmethod
            def get_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                return OkxOrderStatus(
                    ord_id=ord_id or "ord-cancel-1",
                    state="canceled",
                    side="buy",
                    ord_type="limit",
                    price=Decimal("2300"),
                    avg_price=None,
                    size=Decimal("0.01"),
                    filled_size=Decimal("0"),
                    raw={},
                )

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-cancel-1",
            cl_ord_id="cl-cancel-1",
            candle_ts=1,
            entry_reference=Decimal("2300"),
            stop_loss=Decimal("2200"),
            take_profit=Decimal("2400"),
            stop_loss_algo_cl_ord_id=None,
            size=Decimal("0.01"),
            side="buy",
            signal="long",
        )

        cancel_result = engine._cancel_active_order(
            None,  # type: ignore[arg-type]
            config,
            active_order,
            1,
        )

        self.assertEqual(cancel_result.action, "canceled")
        self.assertEqual(waits, [])
        self.assertTrue(any("已确认撤单" in message for message in messages))

    def test_cancel_active_order_keeps_tracking_when_cancel_failure_leaves_live_order(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        class _StubClient:
            cancel_calls = 0

            @classmethod
            def cancel_order(cls, credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                cls.cancel_calls += 1
                raise OkxApiError("操作全部失败")

            @staticmethod
            def get_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                return OkxOrderStatus(
                    ord_id=ord_id or "ord-cancel-2",
                    state="live",
                    side="buy",
                    ord_type="limit",
                    price=Decimal("2300"),
                    avg_price=None,
                    size=Decimal("0.01"),
                    filled_size=Decimal("0"),
                    raw={},
                )

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-cancel-2",
            cl_ord_id="cl-cancel-2",
            candle_ts=1,
            entry_reference=Decimal("2300"),
            stop_loss=Decimal("2200"),
            take_profit=Decimal("2400"),
            stop_loss_algo_cl_ord_id=None,
            size=Decimal("0.01"),
            side="buy",
            signal="long",
        )

        cancel_result = engine._cancel_active_order(
            None,  # type: ignore[arg-type]
            config,
            active_order,
            1,
        )

        self.assertEqual(cancel_result.action, "pending")
        self.assertEqual(_StubClient.cancel_calls, 2)
        self.assertEqual(waits, [])
        self.assertTrue(any("保留旧挂单继续回查" in message for message in messages))

    def test_cancel_active_order_keeps_tracking_when_order_not_found_after_cancel_failure(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        class _StubClient:
            cancel_calls = 0

            @classmethod
            def cancel_order(cls, credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                cls.cancel_calls += 1
                raise OkxApiError("操作全部失败")

            @staticmethod
            def get_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                raise OkxApiError("订单不存在")

            @staticmethod
            def get_pending_orders(credentials, *, environment: str, inst_types: tuple[str, ...], limit: int):  # noqa: ANN001
                return []

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-cancel-3",
            cl_ord_id="cl-cancel-3",
            candle_ts=1,
            entry_reference=Decimal("2300"),
            stop_loss=Decimal("2200"),
            take_profit=Decimal("2400"),
            stop_loss_algo_cl_ord_id=None,
            size=Decimal("0.01"),
            side="buy",
            signal="long",
        )

        cancel_result = engine._cancel_active_order(
            None,  # type: ignore[arg-type]
            config,
            active_order,
            1,
        )

        self.assertEqual(cancel_result.action, "pending")
        self.assertEqual(_StubClient.cancel_calls, 2)
        self.assertEqual(waits, [])
        self.assertTrue(any("挂单列表已找不到旧单" in message for message in messages))

    def test_cancel_active_order_returns_filled_when_cancel_lookup_shows_fill(self) -> None:
        messages: list[str] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:  # noqa: ARG002
                return False

        class _StubClient:
            @staticmethod
            def cancel_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                raise OkxApiError("操作全部失败")

            @staticmethod
            def get_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                return OkxOrderStatus(
                    ord_id=ord_id or "ord-cancel-4",
                    state="filled",
                    side="sell",
                    ord_type="limit",
                    price=Decimal("2315.32"),
                    avg_price=Decimal("2315.11"),
                    size=Decimal("0.01"),
                    filled_size=Decimal("0.01"),
                    raw={},
                )

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托空头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        active_order = ManagedEntryOrder(
            ord_id="ord-cancel-4",
            cl_ord_id="cl-cancel-4",
            candle_ts=1,
            entry_reference=Decimal("2315.32"),
            stop_loss=Decimal("2319.19"),
            take_profit=Decimal("2275.32"),
            stop_loss_algo_cl_ord_id=None,
            size=Decimal("0.01"),
            side="sell",
            signal="short",
        )

        cancel_result = engine._cancel_active_order(
            None,  # type: ignore[arg-type]
            config,
            active_order,
            1,
        )

        self.assertEqual(cancel_result.action, "filled")
        self.assertIsNotNone(cancel_result.status)
        self.assertEqual(cancel_result.status.state, "filled")

    def test_amend_algo_order_recovers_when_pending_stop_is_already_updated(self) -> None:
        messages: list[str] = []
        waits: list[float] = []
        target_stop = Decimal("2200")

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        class _StubClient:
            @staticmethod
            def amend_algo_order(*args, **kwargs):  # noqa: ANN002,ANN003
                raise OkxApiError("SSL handshake timed out")

            @staticmethod
            def get_pending_orders(credentials, *, environment: str, inst_types: tuple[str, ...], limit: int):  # noqa: ANN001
                return [
                    OkxTradeOrderItem(
                        source_kind="algo",
                        source_label="算法委托",
                        created_time=1,
                        update_time=2,
                        inst_id="ETH-USDT-SWAP",
                        inst_type="SWAP",
                        side="sell",
                        pos_side="long",
                        td_mode="cross",
                        ord_type="conditional",
                        state="live",
                        price=None,
                        size=None,
                        filled_size=None,
                        avg_price=None,
                        order_id=None,
                        algo_id="algo-1",
                        client_order_id=None,
                        algo_client_order_id="algo-cl-1",
                        pnl=None,
                        fee=None,
                        fee_currency=None,
                        reduce_only=None,
                        trigger_price=None,
                        trigger_price_type=None,
                        order_price=None,
                        actual_price=None,
                        actual_size=None,
                        actual_side=None,
                        take_profit_trigger_price=None,
                        take_profit_order_price=None,
                        take_profit_trigger_price_type=None,
                        stop_loss_trigger_price=target_stop,
                        stop_loss_order_price=Decimal("-1"),
                        stop_loss_trigger_price_type="last",
                        raw={},
                    )
                ]

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        engine._amend_algo_order_with_recovery(
            None,  # type: ignore[arg-type]
            config,
            trade_instrument=instrument,
            algo_id="algo-1",
            algo_cl_ord_id="algo-cl-1",
            req_id="req-1",
            new_stop_loss_trigger_price=target_stop,
            new_stop_loss_trigger_price_type="last",
        )

        self.assertEqual(waits, [])
        self.assertTrue(any("回查显示已生效" in message for message in messages))

    def test_find_pending_algo_order_by_client_id_matches_target_algo(self) -> None:
        target_order = OkxTradeOrderItem(
            source_kind="algo",
            source_label="算法委托",
            created_time=1,
            update_time=2,
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            side="sell",
            pos_side="long",
            td_mode="cross",
            ord_type="conditional",
            state="live",
            price=None,
            size=None,
            filled_size=None,
            avg_price=None,
            order_id=None,
            algo_id="algo-1",
            client_order_id=None,
            algo_client_order_id="algo-cl-1",
            pnl=None,
            fee=None,
            fee_currency=None,
            reduce_only=None,
            trigger_price=None,
            trigger_price_type=None,
            order_price=None,
            actual_price=None,
            actual_size=None,
            actual_side=None,
            take_profit_trigger_price=None,
            take_profit_order_price=None,
            take_profit_trigger_price_type=None,
            stop_loss_trigger_price=Decimal("2200"),
            stop_loss_order_price=Decimal("-1"),
            stop_loss_trigger_price_type="last",
            raw={},
        )

        class _StubClient:
            @staticmethod
            def get_pending_orders(*args, **kwargs):
                return [
                    OkxTradeOrderItem(
                        source_kind="normal",
                        source_label="普通委托",
                        created_time=1,
                        update_time=1,
                        inst_id="ETH-USDT-SWAP",
                        inst_type="SWAP",
                        side="buy",
                        pos_side="long",
                        td_mode="cross",
                        ord_type="limit",
                        state="live",
                        price=Decimal("2300"),
                        size=Decimal("0.02"),
                        filled_size=Decimal("0"),
                        avg_price=None,
                        order_id="ord-1",
                        algo_id=None,
                        client_order_id="cl-1",
                        algo_client_order_id=None,
                        pnl=None,
                        fee=None,
                        fee_currency=None,
                        reduce_only=None,
                        trigger_price=None,
                        trigger_price_type=None,
                        order_price=None,
                        actual_price=None,
                        actual_size=None,
                        actual_side=None,
                        take_profit_trigger_price=None,
                        take_profit_order_price=None,
                        take_profit_trigger_price_type=None,
                        stop_loss_trigger_price=None,
                        stop_loss_order_price=None,
                        stop_loss_trigger_price_type=None,
                        raw={},
                    ),
                    target_order,
                ]

        engine = StrategyEngine(
            _StubClient(),  # type: ignore[arg-type]
            lambda *_: None,
            strategy_name="EMA 动态委托-多头",
            session_id="S01",
        )
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1m",
            ema_period=3,
            trend_ema_period=5,
            big_ema_period=233,
            atr_period=3,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.02"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        matched = engine._find_pending_algo_order_by_client_id(
            None,  # type: ignore[arg-type]
            config,
            trade_instrument=instrument,
            algo_cl_ord_id="algo-cl-1",
        )

        self.assertIsNotNone(matched)
        self.assertEqual(matched.algo_id, "algo-1")

    def test_dynamic_live_break_even_mode_is_mirrored_for_short(self) -> None:
        stop_loss, next_take_profit, next_trigger_r, moved = _advance_dynamic_stop_live(
            direction="short",
            current_price=Decimal("79.9"),
            entry_price=Decimal("100"),
            risk_per_unit=Decimal("10"),
            current_stop_loss=Decimal("110"),
            next_trigger_r=2,
            tick_size=Decimal("0.1"),
            two_r_break_even=True,
        )

        self.assertTrue(moved)
        self.assertEqual(stop_loss, Decimal("99.9"))
        self.assertEqual(next_take_profit, Decimal("69.9"))
        self.assertEqual(next_trigger_r, 3)

    def test_dynamic_live_break_even_can_disable_fee_offset(self) -> None:
        stop_loss, next_take_profit, next_trigger_r, moved = _advance_dynamic_stop_live(
            direction="long",
            current_price=Decimal("120"),
            entry_price=Decimal("100"),
            risk_per_unit=Decimal("10"),
            current_stop_loss=Decimal("90"),
            next_trigger_r=2,
            tick_size=Decimal("0.1"),
            two_r_break_even=True,
            dynamic_fee_offset_enabled=False,
        )

        self.assertTrue(moved)
        self.assertEqual(stop_loss, Decimal("100"))
        self.assertEqual(next_take_profit, Decimal("130"))
        self.assertEqual(next_trigger_r, 3)

    def test_dynamic_live_time_stop_break_even_moves_long_stop_after_threshold(self) -> None:
        stop_loss, next_take_profit, next_trigger_r, moved = _advance_dynamic_stop_live(
            direction="long",
            current_price=Decimal("100.2"),
            entry_price=Decimal("100"),
            risk_per_unit=Decimal("10"),
            current_stop_loss=Decimal("90"),
            next_trigger_r=2,
            tick_size=Decimal("0.1"),
            holding_bars=10,
            time_stop_break_even_enabled=True,
            time_stop_break_even_bars=10,
        )

        self.assertTrue(moved)
        self.assertEqual(stop_loss, Decimal("100.1"))
        self.assertEqual(next_take_profit, Decimal("120.1"))
        self.assertEqual(next_trigger_r, 2)

    def test_dynamic_live_time_stop_break_even_moves_short_stop_after_threshold(self) -> None:
        stop_loss, next_take_profit, next_trigger_r, moved = _advance_dynamic_stop_live(
            direction="short",
            current_price=Decimal("99.8"),
            entry_price=Decimal("100"),
            risk_per_unit=Decimal("10"),
            current_stop_loss=Decimal("110"),
            next_trigger_r=2,
            tick_size=Decimal("0.1"),
            holding_bars=10,
            time_stop_break_even_enabled=True,
            time_stop_break_even_bars=10,
        )

        self.assertTrue(moved)
        self.assertEqual(stop_loss, Decimal("99.9"))
        self.assertEqual(next_take_profit, Decimal("79.9"))
        self.assertEqual(next_trigger_r, 2)

    def test_dynamic_live_time_stop_break_even_waits_for_bar_threshold(self) -> None:
        stop_loss, next_take_profit, next_trigger_r, moved = _advance_dynamic_stop_live(
            direction="long",
            current_price=Decimal("100.2"),
            entry_price=Decimal("100"),
            risk_per_unit=Decimal("10"),
            current_stop_loss=Decimal("90"),
            next_trigger_r=2,
            tick_size=Decimal("0.1"),
            holding_bars=9,
            time_stop_break_even_enabled=True,
            time_stop_break_even_bars=10,
        )

        self.assertFalse(moved)
        self.assertEqual(stop_loss, Decimal("90"))
        self.assertEqual(next_take_profit, Decimal("120.1"))
        self.assertEqual(next_trigger_r, 2)

    def test_dynamic_live_time_stop_break_even_never_retrogrades_existing_stop(self) -> None:
        stop_loss, next_take_profit, next_trigger_r, moved = _advance_dynamic_stop_live(
            direction="long",
            current_price=Decimal("100.2"),
            entry_price=Decimal("100"),
            risk_per_unit=Decimal("10"),
            current_stop_loss=Decimal("105"),
            next_trigger_r=2,
            tick_size=Decimal("0.1"),
            holding_bars=10,
            time_stop_break_even_enabled=True,
            time_stop_break_even_bars=10,
        )

        self.assertFalse(moved)
        self.assertEqual(stop_loss, Decimal("105"))
        self.assertEqual(next_take_profit, Decimal("120.1"))
        self.assertEqual(next_trigger_r, 2)

    def test_exchange_dynamic_stop_candidate_for_long_requires_price_above_stop(self) -> None:
        self.assertTrue(
            _is_exchange_dynamic_stop_candidate_valid(
                direction="long",
                current_price=Decimal("100.1"),
                candidate_stop_loss=Decimal("100"),
            )
        )
        self.assertFalse(
            _is_exchange_dynamic_stop_candidate_valid(
                direction="long",
                current_price=Decimal("100"),
                candidate_stop_loss=Decimal("100"),
            )
        )
        self.assertFalse(
            _is_exchange_dynamic_stop_candidate_valid(
                direction="long",
                current_price=Decimal("99.9"),
                candidate_stop_loss=Decimal("100"),
            )
        )

    def test_exchange_dynamic_stop_candidate_for_short_requires_price_below_stop(self) -> None:
        self.assertTrue(
            _is_exchange_dynamic_stop_candidate_valid(
                direction="short",
                current_price=Decimal("99.9"),
                candidate_stop_loss=Decimal("100"),
            )
        )
        self.assertFalse(
            _is_exchange_dynamic_stop_candidate_valid(
                direction="short",
                current_price=Decimal("100"),
                candidate_stop_loss=Decimal("100"),
            )
        )
        self.assertFalse(
            _is_exchange_dynamic_stop_candidate_valid(
                direction="short",
                current_price=Decimal("100.1"),
                candidate_stop_loss=Decimal("100"),
            )
        )

    def test_cross_strategy_stop_loss_uses_signal_candle_low_minus_one_atr(self) -> None:
        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
        )
        config = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="15m",
            ema_period=21,
            trend_ema_period=55,
            big_ema_period=233,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="both",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA_BREAKOUT_LONG_ID,
        )
        plan = build_order_plan(
            instrument=instrument,
            config=config,
            order_size=Decimal("2"),
            signal="long",
            entry_reference=Decimal("2500"),
            atr_value=Decimal("10"),
            candle_ts=1,
            signal_candle_low=Decimal("2485.2"),
        )
        self.assertEqual(plan.stop_loss, Decimal("2475.2"))
        self.assertEqual(plan.take_profit, Decimal("2540"))

    def test_okx_read_retry_recovers_from_missing_mark_trigger_price(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]

        attempts = {"count": 0}

        def _flaky_read() -> Decimal:
            attempts["count"] += 1
            if attempts["count"] < 3:
                raise OkxApiError("OKX 未返回有效触发价：ETH-USDT-SWAP type=mark")
            return Decimal("2308.5")

        result = engine._call_okx_read_with_retry("读取触发价格 ETH-USDT-SWAP mark", _flaky_read)

        self.assertEqual(result, Decimal("2308.5"))
        self.assertEqual(attempts["count"], 3)
        self.assertEqual(waits, [1.0, 2.0])
        self.assertTrue(any("进入重试" in message for message in messages))
        self.assertTrue(any("OKX 读取已恢复" in message for message in messages))

    def test_okx_read_retry_recovers_from_vpn_proxy_error(self) -> None:
        messages: list[str] = []
        waits: list[float] = []

        class _StopStub:
            @staticmethod
            def is_set() -> bool:
                return False

            @staticmethod
            def wait(timeout: float) -> bool:
                waits.append(timeout)
                return False

        engine = StrategyEngine(
            None,  # type: ignore[arg-type]
            messages.append,
            strategy_name="EMA 动态委托多头",
            session_id="S01",
        )
        engine._stop_event = _StopStub()  # type: ignore[assignment]

        attempts = {"count": 0}

        def _flaky_read() -> str:
            attempts["count"] += 1
            if attempts["count"] < 3:
                raise RuntimeError("Proxy error while tunneling through VPN")
            return "ok"

        result = engine._call_okx_read_with_retry("读取触发价格 ETH-USDT-SWAP mark", _flaky_read)

        self.assertEqual(result, "ok")
        self.assertEqual(attempts["count"], 3)
        self.assertEqual(waits, [1.0, 2.0])
        self.assertTrue(any("进入重试" in message for message in messages))
        self.assertTrue(any("OKX 读取已恢复" in message for message in messages))
