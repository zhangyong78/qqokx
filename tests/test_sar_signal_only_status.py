from decimal import Decimal
from unittest import TestCase

from okx_quant.engine import StrategyEngine
from okx_quant.models import Instrument, StrategyConfig
from okx_quant.strategy_catalog import STRATEGY_SAR_EF_ID


class SarSignalOnlyStatusTest(TestCase):
    def test_successful_no_signal_snapshot_logs_initialized_strategy_status(self) -> None:
        messages: list[str] = []

        class _StopAfterOneWait:
            def __init__(self) -> None:
                self.stopped = False

            def is_set(self) -> bool:
                return self.stopped

            def wait(self, _timeout: float) -> bool:
                self.stopped = True
                return True

        engine = StrategyEngine(
            object(),  # type: ignore[arg-type]
            messages.append,
            strategy_name="SAR 趋势反手 E/F",
            session_id="SAR-status-test",
        )
        engine._stop_event = _StopAfterOneWait()  # type: ignore[assignment]
        engine._sar_ef_snapshot = lambda _config: ([], [])  # type: ignore[assignment]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.01"),
            trade_mode="cross",
            signal_mode="both",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="last",
            strategy_id=STRATEGY_SAR_EF_ID,
            run_mode="signal_only",
            risk_amount=Decimal("100"),
        )
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )

        engine._run_sar_ef_signal_only(config, instrument)

        startup_messages = [message for message in messages if message.startswith("启动策略 |")]
        self.assertEqual(len(startup_messages), 1)
        self.assertIn("信号标的=ETH-USDT-SWAP", startup_messages[0])
        self.assertIn("下单标的=ETH-USDT-SWAP", startup_messages[0])

