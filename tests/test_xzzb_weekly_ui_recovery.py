import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock

from okx_quant.ui_strategy_sessions import UiStrategySessionsMixin


class TestXzzbWeeklyUiRecovery(unittest.TestCase):
    def _session(self) -> SimpleNamespace:
        config = SimpleNamespace(
            strategy_id="xzzb_weekly_b",
            trade_inst_id="BTC-USDT-SWAP",
            inst_id="BTC-USDT-SWAP",
            environment="demo",
            run_mode="trade",
            tp_sl_mode="local_trade",
            take_profit_mode="fixed",
            position_mode="net",
        )
        return SimpleNamespace(
            session_id="X01", api_name="paper", symbol="BTC-USDT-SWAP", config=config,
            recovery_supported=True, active_trade=None, status="待恢复", runtime_status="待恢复",
            stopped_at=None, ended_reason="", runtime_state={}, pause_after_cleanup=False,
            market_condition_paused=False, log_prefix="[X01]",
            engine=SimpleNamespace(is_running=False),
        )

    def test_auto_restore_probe_skips_generic_live_position_adoption(self) -> None:
        session = self._session()
        credentials = object()
        app = SimpleNamespace(
            sessions={session.session_id: session},
            _recoverable_strategy_sessions={},
            _credentials_for_profile_or_none=MagicMock(return_value=credentials),
            _load_recoverable_live_positions=MagicMock(side_effect=AssertionError("generic position probe used")),
            _select_recoverable_live_position=MagicMock(side_effect=AssertionError("generic position select used")),
        )

        result = UiStrategySessionsMixin._probe_recoverable_session_for_auto_restore(app, session.session_id)

        self.assertTrue(result["ready"])
        self.assertTrue(result["xzzb_durable_recovery"])
        self.assertFalse(result["supports_position_recovery"])
        app._load_recoverable_live_positions.assert_not_called()

    def test_restart_uses_durable_runner_without_generic_stop_management(self) -> None:
        session = self._session()
        credentials = object()
        run = MagicMock()
        start_custom = MagicMock()
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=start_custom,
            _run=run,
            _logger=MagicMock(),
            _notify_error=MagicMock(),
            _stop_event=SimpleNamespace(is_set=lambda: False, set=MagicMock()),
        )
        app = SimpleNamespace(
            sessions={session.session_id: session},
            _recoverable_strategy_sessions={},
            _auto_restore_probe_cache={
                session.session_id: {
                    "ready": True, "credentials": credentials, "trade_inst_id": "BTC-USDT-SWAP",
                    "inst_type": "SWAP", "xzzb_durable_recovery": True,
                    "supports_position_recovery": False,
                }
            },
            _credentials_for_profile_or_none=MagicMock(side_effect=AssertionError("use cached credentials")),
            _build_recoverable_strategy_session_record=lambda _session: SimpleNamespace(api_name="paper"),
            _restart_xzzb_durable_strategy=lambda target_session, target_credentials: UiStrategySessionsMixin._restart_xzzb_durable_strategy(
                app, target_session, target_credentials
            ),
            _load_recoverable_live_positions=MagicMock(side_effect=AssertionError("generic position adoption used")),
            _select_recoverable_live_position=MagicMock(side_effect=AssertionError("generic position adoption used")),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
            root=SimpleNamespace(after=lambda _delay, callback: callback()),
        )

        result = UiStrategySessionsMixin._recover_session(app, session.session_id, auto=True)

        self.assertTrue(result)
        self.assertEqual(session.status, "恢复中")
        start_custom.assert_called_once()
        target = start_custom.call_args.args[0]
        target()
        run.assert_called_once_with(credentials, session.config)
        app._load_recoverable_live_positions.assert_not_called()
        session.engine._monitor_exchange_dynamic_stop = MagicMock()
        session.engine._monitor_exchange_dynamic_stop.assert_not_called()


if __name__ == "__main__":
    unittest.main()
