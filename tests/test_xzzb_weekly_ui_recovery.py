import unittest
import builtins
import dis
from types import SimpleNamespace
from types import FunctionType
from unittest.mock import MagicMock, patch

from okx_quant.engine_strategy_router import EngineStrategyRouter
from okx_quant.strategy_catalog import STRATEGY_XZZB_WEEKLY_B_ID, get_strategy_definition
from okx_quant.ui_shell import UiStrategySessionsMixin, _infer_session_runtime_status


class TestXzzbWeeklyUiRecovery(unittest.TestCase):
    def test_rebound_session_methods_resolve_their_runtime_globals(self) -> None:
        for name, method in vars(UiStrategySessionsMixin).items():
            function = method.__func__ if isinstance(method, (staticmethod, classmethod)) else method
            if not isinstance(function, FunctionType):
                continue
            missing = {
                instruction.argval for instruction in dis.get_instructions(function)
                if instruction.opname == "LOAD_GLOBAL"
                and instruction.argval not in function.__globals__
                and instruction.argval not in vars(builtins)
            }
            with self.subTest(method=name):
                self.assertFalse(missing, f"Runtime globals missing from rebound UI method: {sorted(missing)}")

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

    def test_invalid_instrument_does_not_enter_automatic_recovery_loop(self) -> None:
        for strategy_id in ("sar_ef", "xzzb_weekly_b"):
            for reason in (
                "Instrument ID、Instrument ID code 或 Spread ID 不存在",
                "未找到可交易标的：SOXL-USDT-SWAP",
                "合约在当前环境不可用 | SOXL-USDT-SWAP | demo",
            ):
                with self.subTest(strategy_id=strategy_id, reason=reason):
                    session = self._session()
                    session.config.strategy_id = strategy_id
                    session.ended_reason = reason
                    self.assertTrue(UiStrategySessionsMixin._durable_recovery_needs_manual_check(session))
                    app = SimpleNamespace(sessions={session.session_id: session})
                    self.assertFalse(UiStrategySessionsMixin._recover_session(app, session.session_id, auto=True))

    def test_net_position_mode_precondition_stops_without_creating_recovery(self) -> None:
        for reason in (
            "XZZB B 需要交易所净持仓模式",
            "XZZB B 实盘仅支持净持仓模式",
        ):
            with self.subTest(reason=reason):
                session = self._session()
                session.status = "运行中"
                session.engine.last_run_error = reason
                app = SimpleNamespace(
                    _remove_recoverable_strategy_session=MagicMock(),
                    _upsert_session_row=MagicMock(),
                    _sync_strategy_history_from_session=MagicMock(),
                    _log_session_message=MagicMock(),
                    _upsert_recoverable_strategy_session=MagicMock(),
                )

                self.assertTrue(UiStrategySessionsMixin._mark_durable_strategy_run_failure(app, session))

                self.assertEqual(session.status, "已停止")
                self.assertEqual(session.runtime_status, "已停止")
                self.assertEqual(session.ended_reason, reason)
                app._remove_recoverable_strategy_session.assert_called_once_with(session.session_id)
                app._upsert_recoverable_strategy_session.assert_not_called()
                app._sync_strategy_history_from_session.assert_called_once_with(session)

    def test_hydration_removes_legacy_net_mode_recovery_record(self) -> None:
        history_record = SimpleNamespace(
            ended_reason="XZZB B 需要交易所净持仓模式",
            status="待恢复",
            stopped_at=None,
        )
        recovery_record = SimpleNamespace(
            session_id="XAU-OLD",
            history_record_id="HIST-OLD",
            updated_at=None,
        )
        app = SimpleNamespace(
            _recoverable_strategy_sessions={"XAU-OLD": recovery_record},
            sessions={},
            _strategy_history_by_id={"HIST-OLD": history_record},
            _remove_recoverable_strategy_session=MagicMock(),
            _upsert_strategy_history_record=MagicMock(),
        )

        UiStrategySessionsMixin._hydrate_recoverable_strategy_sessions(app)

        app._remove_recoverable_strategy_session.assert_called_once_with("XAU-OLD")
        app._upsert_strategy_history_record.assert_called_once_with(history_record)
        self.assertEqual(history_record.status, "已停止")
        self.assertIsNotNone(history_record.stopped_at)
        self.assertNotIn("XAU-OLD", app.sessions)

    def test_hydration_rechecks_legacy_blocks_and_preserves_new_manual_checks(self) -> None:
        for reason, expected_status in (
            ("XZZB B 无法确认标的无其他委托，禁止操作", "待恢复"),
            ("BNB XZZB 历史持仓不再自动恢复；交易所当前仍有持仓，策略未接管、未下单，请人工核查后再启动", "待恢复"),
            ("BNB XZZB 历史持仓不再自动恢复；原成交或保护单无法核验，请人工核查", "待人工核对"),
            ("XZZB B 检测到标的普通活动委托，需人工核查", "待人工核对"),
            ("XZZB B 委托尚未确认终态，保留意图等待恢复", "待人工核对"),
        ):
            with self.subTest(reason=reason):
                record = SimpleNamespace(
                    session_id="XAU-OLD", history_record_id="HIST-OLD",
                    strategy_id=STRATEGY_XZZB_WEEKLY_B_ID, config_snapshot={},
                    api_name="paper", symbol="XAU-USDT-SWAP", log_file_path=None,
                    direction_label="双向", run_mode_label="自动交易", started_at=None,
                    updated_at=None, recovery_root_dir=None, runtime_state={},
                )
                app = SimpleNamespace(
                    _recoverable_strategy_sessions={record.session_id: record},
                    sessions={}, _strategy_history_by_id={record.history_record_id: SimpleNamespace(ended_reason=reason)},
                    _build_notifier=MagicMock(), _build_session_notifier=MagicMock(return_value=None),
                    _create_session_engine=MagicMock(), _strategy_session_supports_recovery=MagicMock(return_value=True),
                    _update_session_counter_from_session_id=MagicMock(),
                    _refresh_session_financials_from_trade_ledger=MagicMock(),
                )
                config = self._session().config
                config.bar = "4H"
                config.mtf_filter_bar = None
                with patch("okx_quant.ui_shell._deserialize_strategy_config_snapshot", return_value=config):
                    UiStrategySessionsMixin._hydrate_recoverable_strategy_sessions(app)

                session = app.sessions[record.session_id]
                self.assertEqual(session.runtime_status, expected_status)
                self.assertEqual(UiStrategySessionsMixin._durable_recovery_needs_manual_check(session), expected_status == "待人工核对")

    def test_order_recheck_retry_and_recovery_update_session_status(self) -> None:
        self.assertEqual(
            _infer_session_runtime_status("XZZB B 委托读取未完成 | HTTP 403", "等待信号"),
            "委托核验重试中",
        )
        for status in ("持仓监控中", "等待信号"):
            self.assertEqual(
                _infer_session_runtime_status(f"XZZB B 委托读取已恢复 | 状态={status}", "委托核验重试中"),
                status,
            )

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
