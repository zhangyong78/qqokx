import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from okx_quant.engine_strategy_router import EngineStrategyRouter
from okx_quant.strategy_catalog import STRATEGY_XZZB_WEEKLY_B_ID, get_strategy_definition
from okx_quant.ui_strategy_sessions import UiStrategySessionsMixin


class TestXzzbWeeklyUiRecovery(unittest.TestCase):
    def test_xzzb_session_name_matches_resolved_confirmation_period(self) -> None:
        definition = get_strategy_definition(STRATEGY_XZZB_WEEKLY_B_ID)
        self.assertEqual(definition.name, "XZZB B 多周期过滤")
        self.assertEqual(
            UiStrategySessionsMixin._strategy_session_display_name(
                definition, SimpleNamespace(bar="1H", mtf_filter_bar=None),
            ),
            "XZZB B 日线过滤",
        )
        self.assertEqual(
            UiStrategySessionsMixin._strategy_session_display_name(
                definition, SimpleNamespace(bar="1D", mtf_filter_bar=None),
            ),
            "XZZB B 周线过滤",
        )

    def test_durable_stop_cleanup_keeps_original_trading_environment(self) -> None:
        for strategy_id in ("xzzb_weekly_b", "sar_ef"):
            with self.subTest(strategy_id=strategy_id):
                session = self._session()
                session.config.strategy_id = strategy_id
                credentials = object()
                load_snapshot = MagicMock(side_effect=RuntimeError("50101 current environment"))
                app = SimpleNamespace(_load_strategy_stop_cleanup_snapshot=load_snapshot)

                with self.assertRaisesRegex(RuntimeError, "50101"):
                    UiStrategySessionsMixin._load_strategy_stop_cleanup_snapshot_with_fallback(
                        app, session, credentials,
                    )

                load_snapshot.assert_called_once_with(session, credentials, "demo")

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
        self.assertFalse(result["supports_position_recovery"])
        app._load_recoverable_live_positions.assert_not_called()

    def test_safety_reconciliation_failure_requires_manual_check_before_auto_retry(self) -> None:
        session = self._session()
        session.ended_reason = "XZZB B 持仓数量与归属记录不一致，禁止操作"
        self.assertTrue(UiStrategySessionsMixin._durable_recovery_needs_manual_check(session))
        session.ended_reason = "网络超时"
        self.assertFalse(UiStrategySessionsMixin._durable_recovery_needs_manual_check(session))

    def test_router_stop_reason_survives_delayed_ui_logging_and_blocks_auto_recovery(self) -> None:
        for strategy_id, reason in (
            ("xzzb_weekly_b", "XZZB B 委托尚未确认终态，保留意图等待恢复"),
            ("sar_ef", "SAR 实际持仓与记录不一致"),
        ):
            with self.subTest(strategy_id=strategy_id):
                session = self._session()
                session.config.strategy_id = strategy_id
                session.status = "运行中"
                session.engine._get_instrument_with_retry = MagicMock(side_effect=RuntimeError(reason))
                session.engine._logger = MagicMock()
                session.engine._notify_error = MagicMock()
                session.engine._stop_event = MagicMock()
                with patch("okx_quant.engine_strategy_router.get_strategy_runtime_profile"):
                    EngineStrategyRouter(session.engine).run(object(), session.config)
                app = SimpleNamespace(
                    sessions={session.session_id: session},
                    _upsert_recoverable_strategy_session=MagicMock(),
                )
                self.assertTrue(UiStrategySessionsMixin._mark_durable_strategy_run_failure(app, session))
                self.assertEqual(session.runtime_status, "待人工核对")
                self.assertEqual(session.ended_reason, reason)
                app._upsert_recoverable_strategy_session.assert_called_once_with(session)
                self.assertFalse(UiStrategySessionsMixin._recover_session(app, session.session_id, auto=True))

    def test_restart_uses_durable_runner_without_generic_stop_management(self) -> None:
        session = self._session()
        credentials = object()
        start = MagicMock()
        session.engine = SimpleNamespace(
            is_running=False,
            start=start,
        )
        app = SimpleNamespace(
            sessions={session.session_id: session},
            _recoverable_strategy_sessions={},
            _auto_restore_probe_cache={
                session.session_id: {
                    "ready": True, "credentials": credentials, "trade_inst_id": "BTC-USDT-SWAP",
                    "inst_type": "SWAP",
                    "supports_position_recovery": False,
                }
            },
            _credentials_for_profile_or_none=MagicMock(side_effect=AssertionError("use cached credentials")),
            _build_recoverable_strategy_session_record=lambda _session: SimpleNamespace(api_name="paper"),
            _restart_durable_strategy=lambda target_session, target_credentials: UiStrategySessionsMixin._restart_durable_strategy(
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

        for strategy_id in ("xzzb_weekly_b", "sar_ef"):
            with self.subTest(strategy_id=strategy_id):
                session.config.strategy_id = strategy_id
                app._auto_restore_probe_cache[session.session_id] = {"credentials": credentials}
                start.reset_mock()
                self.assertTrue(UiStrategySessionsMixin._recover_session(app, session.session_id, auto=True))
                self.assertEqual(session.status, "恢复中")
                start.assert_called_once_with(credentials, session.config)
        app._load_recoverable_live_positions.assert_not_called()
        session.engine._monitor_exchange_dynamic_stop = MagicMock()
        session.engine._monitor_exchange_dynamic_stop.assert_not_called()

if __name__ == "__main__":
    unittest.main()
