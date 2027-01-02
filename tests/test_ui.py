from __future__ import annotations

import json
import inspect
from decimal import Decimal
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import MagicMock, patch

from okx_quant.backtest_ui import BacktestWindow
from okx_quant.client_order_id import CUSTOM_ORDER_ID_PREFIX, with_custom_order_id_prefix
from okx_quant.models import StrategyConfig
from okx_quant.okx_client import Instrument, OkxOrderResult, OkxOrderStatus, OkxPosition, OkxPositionHistoryItem
from okx_quant.persistence import build_profile_switch_password_snapshot
from okx_quant.persistence import load_notification_snapshot, save_notification_snapshot
from okx_quant.strategy_catalog import (
    STRATEGY_DEFINITIONS,
    STRATEGY_BTC_EMA55_SLOPE_SHORT_ID,
    STRATEGY_DYNAMIC_LONG_ID,
    STRATEGY_DYNAMIC_MTF_LONG_ID,
    STRATEGY_DYNAMIC_SHORT_ID,
    STRATEGY_EMA5_EMA8_ID,
    STRATEGY_EMA55_SLOPE_SHORT_ID,
    STRATEGY_EMA_BREAKOUT_LONG_ID,
    STRATEGY_XZZB_WEEKLY_B_ID,
)
from okx_quant.strategies.xzzb_weekly import backtest_confirmation_bar
from okx_quant.upgrade_launch import (
    UPGRADE_LAUNCH_MODE_AUTO,
    UPGRADE_LAUNCH_MODE_CUSTOM,
    UPGRADE_LAUNCH_MODE_NONE,
    UpgradeLaunchManager,
)
from okx_quant.trader_desk import TraderDraftRecord, TraderRunState, TraderSlotRecord
from okx_quant.semi_auto_desk import SemiAutoDeskSnapshot, SemiAutoPoolRecord, SemiAutoTaskRecord
from okx_quant.strategy_status_email import StrategyStatusEmailContent
from okx_quant.ui import (
    ENV_OPTIONS,
    NormalStrategyBookFilters,
    NormalStrategyBookSummary,
    ProfilePositionSnapshot,
    QuantApp,
    RefreshHealthState,
    StrategyHistoryRecord,
    StrategyHistoryFilters,
    StrategyTradeLedgerRecord,
    StrategyStopCleanupResult,
    StrategyTradeReconciliationSnapshot,
    StrategyTradeRuntimeState,
    _build_normal_strategy_book_filter_options,
    _build_normal_strategy_book_group_rows,
    _build_normal_strategy_book_ledger_rows,
    _build_normal_strategy_book_summary,
    _build_app_restart_command,
    _build_upgrade_confirmation_message,
    _upgrade_launch_settings_help_text,
    _build_current_position_note_record,
    _build_group_row_values,
    _build_history_position_note_record,
    _build_launch_parameter_hint_text,
    _build_minimum_order_risk_hint_text,
    _build_position_ticker_map,
    _build_strategy_history_filter_options,
    _build_order_size_mode_hint_text,
    _build_dynamic_protection_hint_text,
    _build_strategy_start_confirmation_message,
    _build_trend_parameter_hint_text,
    _build_strategy_template_payload,
    build_strategy_group_id,
    _build_fixed_order_size_hint_text,
    _coerce_log_file_path,
    _filter_position_history_items,
    _parse_position_history_local_date,
    _filter_positions,
    _format_network_error_message,
    _format_okx_ms_timestamp,
    _format_position_note_summary,
    _history_display_amount,
    _infer_session_runtime_status,
    _inherit_position_history_notes,
    _mark_refresh_health_failure,
    _mark_refresh_health_success,
    _merge_history_cache_records,
    _order_item_from_cache,
    _decorate_position_history_records,
    _collapse_position_history_records,
    _position_history_item_from_cache,
    _position_history_incremental_close_total,
    _position_history_is_partial_close,
    _position_history_note_summary_text,
    _format_trade_order_coin_size,
    _position_history_note_key,
    _position_note_current_key,
    _position_realized_pnl_usdt,
    _position_tree_row_id,
    _prune_closed_current_position_notes,
    _reconcile_current_position_note_records,
    _refresh_indicator_badge_text,
    _refresh_health_is_stale,
    _resolve_import_api_profile,
    _serialize_strategy_config_snapshot,
    _session_order_prefixes,
    _strategy_template_record_from_payload,
    _trade_order_belongs_to_session,
    _trade_order_program_owner_label,
    _trade_order_session_role,
    _app_restart_workdir,
    _extract_log_field_decimal,
)


class UiHelpersTest(TestCase):
    def test_strategy_group_id_is_stable_but_scoped_to_api_and_parameters(self) -> None:
        common = {
            "strategy_id": "ema_dynamic_long",
            "strategy_name": "EMA 动态委托做多",
            "symbol": "SOL-USDT-SWAP",
            "direction_label": "只做多",
            "run_mode_label": "交易并下单",
            "config_snapshot": {"bar": "15m", "ema_period": 21},
        }
        first = build_strategy_group_id(api_name="ReapAi", **common)
        repeated = build_strategy_group_id(api_name="ReapAi", **common)
        other_api = build_strategy_group_id(api_name="xhb", **common)
        other_parameters = build_strategy_group_id(
            api_name="ReapAi",
            **{**common, "config_snapshot": {"bar": "15m", "ema_period": 34}},
        )

        self.assertEqual(first, repeated)
        self.assertNotEqual(first, other_api)
        self.assertNotEqual(first, other_parameters)

    def test_semi_auto_strategy_definitions_return_all_launchable_builtin_strategies(self) -> None:
        entries = QuantApp.semi_auto_strategy_definitions(SimpleNamespace())

        self.assertEqual(entries, STRATEGY_DEFINITIONS)
        self.assertIn(STRATEGY_DYNAMIC_LONG_ID, [item.strategy_id for item in entries])
        self.assertIn(STRATEGY_DYNAMIC_MTF_LONG_ID, [item.strategy_id for item in entries])

    def test_semi_auto_template_uses_selected_library_strategy_not_launcher_variables(self) -> None:
        app = SimpleNamespace(
            strategy_name="EMA55 slope short",
            symbol="BTC-USDT-SWAP",
            bar="4H",
        )

        record = QuantApp.build_semi_auto_strategy_template(
            app,
            STRATEGY_DYNAMIC_LONG_ID,
            {"symbol": "ETH-USDT-SWAP", "bar": "1H", "signal_mode": "long_only"},
            "real",
        )

        self.assertEqual(record.strategy_id, STRATEGY_DYNAMIC_LONG_ID)
        self.assertEqual(record.api_name, "real")
        self.assertEqual(record.symbol, "ETH-USDT-SWAP")
        self.assertEqual(record.direction_label, "只做多")
        self.assertEqual(record.config.bar, "1H")
        self.assertEqual(record.config.run_mode, "trade")

    def test_semi_auto_template_rejects_unknown_strategy(self) -> None:
        with self.assertRaises(ValueError):
            QuantApp.build_semi_auto_strategy_template(
                SimpleNamespace(),
                "not-a-strategy",
                {"symbol": "ETH-USDT-SWAP"},
                "real",
            )

    def test_semi_auto_templates_supply_a_live_order_size_for_every_library_strategy(self) -> None:
        for definition in STRATEGY_DEFINITIONS:
            with self.subTest(strategy_id=definition.strategy_id):
                record = QuantApp.build_semi_auto_strategy_template(
                    SimpleNamespace(),
                    definition.strategy_id,
                    {"symbol": "ETH-USDT-SWAP"},
                    "real",
                )
                self.assertTrue(
                    (record.config.risk_amount is not None and record.config.risk_amount > 0)
                    or record.config.order_size > 0
                )

    def test_semi_auto_template_reapplies_ema5_8_fixed_extra_values(self) -> None:
        record = QuantApp.build_semi_auto_strategy_template(
            SimpleNamespace(),
            STRATEGY_EMA5_EMA8_ID,
            {"symbol": "ETH-USDT-SWAP", "risk_amount": "999", "order_size": "7"},
            "real",
        )

        self.assertEqual(record.config.risk_amount, Decimal("10"))
        self.assertEqual(record.config.order_size, Decimal("0"))

    def test_semi_auto_snapshot_provider_works_after_shell_global_rebinding(self) -> None:
        pool = SemiAutoPoolRecord("P001", "主操盘", "real", Decimal("1000"))
        task = SemiAutoTaskRecord(task_id="P001-1", pool_id="P001", template_payload={})

        snapshot = QuantApp._semi_auto_desk_snapshot_for_ui(
            SimpleNamespace(_semi_auto_desk_pools=[pool], _semi_auto_desk_tasks=[task])
        )

        self.assertIsInstance(snapshot, SemiAutoDeskSnapshot)
        self.assertEqual(snapshot.pools, [pool])
        self.assertEqual(snapshot.tasks, [task])

    @patch("okx_quant.ui_shell._build_strategy_template_payload_from_record")
    @patch("okx_quant.ui_shell.SemiAutoStrategyLibraryDialog")
    def test_open_semi_auto_strategy_library_uses_pool_api_and_adds_confirmed_task(
        self,
        dialog_class: MagicMock,
        serializer: MagicMock,
    ) -> None:
        pool = SemiAutoPoolRecord("P001", "主操盘", "real", Decimal("1000"))
        desk_window = SimpleNamespace(refresh=MagicMock())
        record = SimpleNamespace(
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
        )
        payload = {"strategy_id": STRATEGY_DYNAMIC_LONG_ID, "symbol": "ETH-USDT-SWAP"}
        serializer.return_value = payload
        add_task = MagicMock()
        app = SimpleNamespace(
            root=object(),
            _semi_auto_desk_pools=[pool],
            _semi_auto_desk_window=desk_window,
            semi_auto_strategy_definitions=lambda: STRATEGY_DEFINITIONS,
            semi_auto_strategy_parameter_defaults=MagicMock(),
            build_semi_auto_strategy_template=MagicMock(),
            add_semi_auto_task=add_task,
            _enqueue_log=MagicMock(),
        )

        QuantApp.open_semi_auto_strategy_library(app, "P001", "wait_one")

        dialog_class.assert_called_once()
        kwargs = dialog_class.call_args.kwargs
        self.assertEqual(kwargs["definitions"], STRATEGY_DEFINITIONS)
        self.assertEqual(kwargs["initial_api_name"], "real")
        kwargs["on_confirm"](record)
        serializer.assert_called_once_with(record)
        add_task.assert_called_once_with("P001", payload, "wait_one")
        desk_window.refresh.assert_called_once_with()

    @patch("okx_quant.ui_shell.load_semi_auto_desk_snapshot")
    def test_semi_auto_snapshot_load_works_after_shell_global_rebinding(self, load_snapshot: MagicMock) -> None:
        pool = SemiAutoPoolRecord("P001", "主操盘", "real", Decimal("1000"))
        load_snapshot.return_value = SemiAutoDeskSnapshot(pools=[pool], tasks=[])
        app = SimpleNamespace(
            _semi_auto_desk_pools=[],
            _semi_auto_desk_tasks=[],
            _enqueue_log=MagicMock(),
            _save_semi_auto_desk_snapshot=MagicMock(),
        )

        QuantApp._load_semi_auto_desk_snapshot(app)

        self.assertEqual(app._semi_auto_desk_pools, [pool])
        self.assertEqual(app._semi_auto_desk_tasks, [])
        app._enqueue_log.assert_not_called()

    @staticmethod
    def _semi_auto_task(
        task_id: str,
        *,
        pool_id: str = "P001",
        session_id: str = "",
        symbol: str = "ETH-USDT-SWAP",
        direction_label: str = "只做多",
        status: str = "running",
        mode: str = "wait_one",
    ) -> SemiAutoTaskRecord:
        return SemiAutoTaskRecord(
            task_id=task_id,
            pool_id=pool_id,
            template_payload={},
            session_id=session_id,
            symbol=symbol,
            direction_label=direction_label,
            status=status,
            mode=mode,
        )

    def test_single_check_task_stops_when_first_evaluation_reports_no_entry(self) -> None:
        task = self._semi_auto_task("P001-1", session_id="S01", mode="evaluate_once")
        request_stop = MagicMock(return_value=True)
        app = SimpleNamespace(
            _semi_auto_desk_tasks=[task],
            _save_semi_auto_desk_snapshot=MagicMock(),
            _request_stop_strategy_session=request_stop,
        )
        session = SimpleNamespace(session_id="S01", semi_auto_task_id=task.task_id)

        QuantApp._apply_semi_auto_runtime_message(app, session, "当前无法生成挂单 | 条件未满足")

        self.assertEqual(task.status, "completed_no_signal")
        self.assertEqual(task.ended_reason, "本次无信号")
        request_stop.assert_called_once_with(
            "S01",
            ended_reason="半自动单次判断无信号",
            source_label="半自动操盘台",
            show_dialog=False,
        )

    def test_single_check_task_stops_when_standard_engine_reports_no_signal(self) -> None:
        task = self._semi_auto_task("P001-1", session_id="S01", mode="evaluate_once")
        request_stop = MagicMock(return_value=True)
        app = SimpleNamespace(
            _semi_auto_desk_tasks=[task],
            _save_semi_auto_desk_snapshot=MagicMock(),
            _request_stop_strategy_session=request_stop,
        )
        session = SimpleNamespace(session_id="S01", semi_auto_task_id=task.task_id)

        QuantApp._apply_semi_auto_runtime_message(app, session, "当前无信号 | EMA55 斜率条件未满足")

        self.assertEqual(task.status, "completed_no_signal")
        request_stop.assert_called_once()

    def test_semi_auto_task_direction_identifies_opposite_direction_pair(self) -> None:
        long_task = self._semi_auto_task("P001-1", direction_label="只做多")
        short_task = self._semi_auto_task("P001-2", direction_label="只做空")

        self.assertEqual(QuantApp._semi_auto_task_direction(long_task), "long")
        self.assertEqual(QuantApp._semi_auto_task_direction(short_task), "short")
        self.assertIs(
            QuantApp._semi_auto_net_position_conflict_task([long_task, short_task], long_task, position_mode="net"),
            short_task,
        )
        self.assertIsNone(
            QuantApp._semi_auto_net_position_conflict_task([long_task, short_task], long_task, position_mode="long_short")
        )

    def test_interrupted_semi_auto_tasks_are_made_safe_after_restart(self) -> None:
        waiting = self._semi_auto_task("P001-1", session_id="S01", status="running")
        opened = self._semi_auto_task("P001-2", session_id="S02", status="opened")

        changed = QuantApp._normalize_interrupted_semi_auto_tasks([waiting, opened], now=datetime(2026, 7, 28, 12, 0))

        self.assertTrue(changed)
        self.assertEqual(waiting.status, "queued")
        self.assertEqual(waiting.session_id, "")
        self.assertEqual(waiting.ended_reason, "程序重启，需人工重新启动")
        self.assertEqual(opened.status, "failed")
        self.assertEqual(opened.ended_reason, "程序重启，需人工核对实际仓位")

    def test_first_opened_task_blocks_unfilled_same_symbol_direction_task(self) -> None:
        entered = self._semi_auto_task("P001-1", session_id="S01")
        waiting = self._semi_auto_task("P001-2", session_id="S02")
        request_stop = MagicMock(return_value=True)
        app = SimpleNamespace(
            _semi_auto_desk_pools=[
                SemiAutoPoolRecord("P001", "主操盘", "real", Decimal("1000")),
            ],
            _semi_auto_desk_tasks=[entered, waiting],
            _save_semi_auto_desk_snapshot=MagicMock(),
            _request_stop_strategy_session=request_stop,
        )
        session = SimpleNamespace(session_id="S01", semi_auto_task_id=entered.task_id)

        QuantApp._apply_semi_auto_task_opened(app, session)

        self.assertEqual(entered.status, "opened")
        self.assertEqual(waiting.status, "blocked_conflict")
        self.assertEqual(waiting.ended_reason, "仓位冲突未执行")
        request_stop.assert_called_once_with(
            "S02",
            ended_reason="仓位冲突未执行",
            source_label="半自动操盘台仓位冲突",
            show_dialog=False,
        )

    def test_settlement_marks_wait_one_task_completed_then_stops_session(self) -> None:
        task = self._semi_auto_task("P001-1", session_id="S01", status="settling")
        request_stop = MagicMock(return_value=True)
        app = SimpleNamespace(
            _semi_auto_desk_tasks=[task],
            _save_semi_auto_desk_snapshot=MagicMock(),
            _request_stop_strategy_session=request_stop,
        )
        session = SimpleNamespace(session_id="S01", semi_auto_task_id=task.task_id)
        ledger = SimpleNamespace(record_id="L01", semi_auto_task_id=task.task_id, close_reason="止盈")

        QuantApp._apply_semi_auto_task_settlement(app, session, ledger)

        self.assertEqual(task.status, "completed_closed")
        self.assertEqual(task.ended_reason, "止盈")
        self.assertEqual(task.ledger_record_id, "L01")
        request_stop.assert_called_once_with(
            "S01",
            ended_reason="半自动本次交易已结算",
            source_label="半自动操盘台",
            show_dialog=False,
        )

    def test_reconciliation_settles_linked_semi_auto_task(self) -> None:
        task = self._semi_auto_task("P001-1", session_id="S01", status="settling")
        request_stop = MagicMock(return_value=True)
        session = SimpleNamespace(session_id="S01", semi_auto_task_id=task.task_id, active_trade=None)
        ledger = SimpleNamespace(record_id="L01", semi_auto_task_id=task.task_id, close_reason="止盈")
        app = SimpleNamespace(
            sessions={session.session_id: session},
            _semi_auto_desk_tasks=[task],
            _save_semi_auto_desk_snapshot=MagicMock(),
            _request_stop_strategy_session=request_stop,
            _upsert_strategy_trade_ledger_record=MagicMock(),
            _refresh_session_financials_from_trade_ledger=MagicMock(),
            _refresh_running_session_summary=MagicMock(),
            _log_session_message=MagicMock(),
            _apply_trader_desk_reconciliation=MagicMock(),
            _apply_semi_auto_task_settlement=QuantApp._apply_semi_auto_task_settlement,
            _clear_session_manual_management_state=MagicMock(),
            _publish_session_trade_settlement_result=MagicMock(),
        )
        result = SimpleNamespace(
            session_id=session.session_id,
            round_id="R01",
            environment_note="",
            error_message="",
            ledger_record=ledger,
            attribution_summary="归因完成",
            cumulative_summary="累计完成",
        )

        QuantApp._apply_strategy_trade_reconciliation_result(app, result)

        self.assertEqual(task.status, "completed_closed")
        self.assertEqual(task.ledger_record_id, "L01")
        request_stop.assert_called_once()

    def test_trade_ledger_payload_round_trip_keeps_semi_auto_task_identity(self) -> None:
        record = StrategyTradeLedgerRecord(
            record_id="L01",
            history_record_id="H01",
            session_id="S01",
            api_name="real",
            strategy_id="ema_dynamic_long",
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            environment="live",
            closed_at=datetime(2026, 7, 28, 10, 0),
            net_pnl=Decimal("12.34"),
            semi_auto_pool_id="P001",
            semi_auto_task_id="P001-1",
        )

        payload = QuantApp._trade_ledger_payload(record)
        restored = QuantApp._trade_ledger_record_from_payload(QuantApp.__new__(QuantApp), payload)

        self.assertEqual(restored.semi_auto_pool_id, "P001")
        self.assertEqual(restored.semi_auto_task_id, "P001-1")

    def test_decorate_position_history_records_marks_partial_close_and_increment(self) -> None:
        first_partial = OkxPositionHistoryItem(
            update_time=1775023544581,
            inst_id="BTC-USD-260626",
            inst_type="FUTURES",
            mgn_mode="cross",
            pos_side="net",
            direction="short",
            open_avg_price=Decimal("71544.81"),
            close_avg_price=Decimal("68913.21"),
            close_size=Decimal("1424"),
            pnl=Decimal("0.0760062583848"),
            realized_pnl=Decimal("0.9662040588328357"),
            settle_pnl=Decimal("0"),
            raw={"posId": "3153500435885170688", "cTime": "1766484036639", "uTime": "1775023544581"},
        )
        latest_partial = OkxPositionHistoryItem(
            update_time=1782195915590,
            inst_id="BTC-USD-260626",
            inst_type="FUTURES",
            mgn_mode="cross",
            pos_side="net",
            direction="short",
            open_avg_price=Decimal("68491.42"),
            close_avg_price=Decimal("67217.79"),
            close_size=Decimal("2759"),
            pnl=Decimal("0.07632582993809"),
            realized_pnl=Decimal("1.0310427751331068"),
            settle_pnl=Decimal("0"),
            raw={"posId": "3153500435885170688", "cTime": "1766484036639", "uTime": "1782195915590"},
        )
        independent_cycle = OkxPositionHistoryItem(
            update_time=1780646422967,
            inst_id="BTC-USD-260605",
            inst_type="FUTURES",
            mgn_mode="cross",
            pos_side="net",
            direction="short",
            open_avg_price=Decimal("62766.00"),
            close_avg_price=Decimal("62703.94"),
            close_size=Decimal("197.4"),
            pnl=Decimal("0.00031125496059"),
            realized_pnl=Decimal("0.0002325984646705"),
            settle_pnl=Decimal("0"),
            raw={"posId": "3628698346731446272", "cTime": "1780646366221", "uTime": "1780646422967"},
        )

        decorated = _decorate_position_history_records(
            [
                {"inst_id": first_partial.inst_id, "inst_type": first_partial.inst_type, "mgn_mode": first_partial.mgn_mode, "pos_side": first_partial.pos_side, "direction": first_partial.direction, "open_avg_price": str(first_partial.open_avg_price), "close_avg_price": str(first_partial.close_avg_price), "close_size": str(first_partial.close_size), "pnl": str(first_partial.pnl), "realized_pnl": str(first_partial.realized_pnl), "settle_pnl": str(first_partial.settle_pnl), "update_time": first_partial.update_time, "raw": dict(first_partial.raw)},
                {"inst_id": independent_cycle.inst_id, "inst_type": independent_cycle.inst_type, "mgn_mode": independent_cycle.mgn_mode, "pos_side": independent_cycle.pos_side, "direction": independent_cycle.direction, "open_avg_price": str(independent_cycle.open_avg_price), "close_avg_price": str(independent_cycle.close_avg_price), "close_size": str(independent_cycle.close_size), "pnl": str(independent_cycle.pnl), "realized_pnl": str(independent_cycle.realized_pnl), "settle_pnl": str(independent_cycle.settle_pnl), "update_time": independent_cycle.update_time, "raw": dict(independent_cycle.raw)},
                {"inst_id": latest_partial.inst_id, "inst_type": latest_partial.inst_type, "mgn_mode": latest_partial.mgn_mode, "pos_side": latest_partial.pos_side, "direction": latest_partial.direction, "open_avg_price": str(latest_partial.open_avg_price), "close_avg_price": str(latest_partial.close_avg_price), "close_size": str(latest_partial.close_size), "pnl": str(latest_partial.pnl), "realized_pnl": str(latest_partial.realized_pnl), "settle_pnl": str(latest_partial.settle_pnl), "update_time": latest_partial.update_time, "raw": dict(latest_partial.raw)},
            ]
        )
        decorated_items = [_position_history_item_from_cache(record) for record in decorated]
        decorated_items = [item for item in decorated_items if item is not None]

        self.assertEqual(len(decorated_items), 3)
        self.assertTrue(_position_history_is_partial_close(decorated_items[0]))
        self.assertEqual(_position_history_incremental_close_total(decorated_items[0]), Decimal("1424"))
        self.assertFalse(_position_history_is_partial_close(decorated_items[1]))
        self.assertFalse(_position_history_is_partial_close(decorated_items[2]))
        self.assertEqual(_position_history_incremental_close_total(decorated_items[2]), Decimal("1335"))
        self.assertEqual(_position_history_note_summary_text(decorated_items[0], ""), "部分平仓")

    def test_collapse_position_history_records_keeps_only_latest_snapshot_per_lifecycle(self) -> None:
        records = [
            {
                "inst_id": "BTC-USD-260626",
                "inst_type": "FUTURES",
                "mgn_mode": "cross",
                "pos_side": "net",
                "direction": "short",
                "open_avg_price": "71544.81",
                "close_avg_price": "68913.21",
                "close_size": "1424",
                "pnl": "0.0760062583848",
                "realized_pnl": "0.9662040588328357",
                "settle_pnl": "0",
                "update_time": 1775023544581,
                "raw": {
                    "posId": "3153500435885170688",
                    "cTime": "1766484036639",
                    "uTime": "1775023544581",
                    "closeTotalPos": "1424",
                    "openMaxPos": "2670",
                },
            },
            {
                "inst_id": "BTC-USD-260626",
                "inst_type": "FUTURES",
                "mgn_mode": "cross",
                "pos_side": "net",
                "direction": "short",
                "open_avg_price": "71812.33",
                "close_avg_price": "69512.06",
                "close_size": "1647",
                "pnl": "0.07589504125071",
                "realized_pnl": "0.8077364316888233",
                "settle_pnl": "0",
                "update_time": 1780117969243,
                "raw": {
                    "posId": "3153500435885170688",
                    "cTime": "1766484036639",
                    "uTime": "1780117969243",
                    "closeTotalPos": "1647",
                    "openMaxPos": "2670",
                },
            },
            {
                "inst_id": "BTC-USD-260605",
                "inst_type": "FUTURES",
                "mgn_mode": "cross",
                "pos_side": "net",
                "direction": "short",
                "open_avg_price": "62766.00",
                "close_avg_price": "62703.94",
                "close_size": "197.4",
                "pnl": "0.00031125496059",
                "realized_pnl": "0.0002325984646705",
                "settle_pnl": "0",
                "update_time": 1780646422967,
                "raw": {
                    "posId": "3628698346731446272",
                    "cTime": "1780646366221",
                    "uTime": "1780646422967",
                    "closeTotalPos": "197.4",
                    "openMaxPos": "197.4",
                },
            },
        ]

        collapsed = _collapse_position_history_records(records)
        collapsed_items = [_position_history_item_from_cache(record) for record in collapsed]
        collapsed_items = [item for item in collapsed_items if item is not None]

        self.assertEqual(len(collapsed_items), 2)
        self.assertEqual(collapsed_items[0].inst_id, "BTC-USD-260605")
        self.assertEqual(collapsed_items[1].inst_id, "BTC-USD-260626")
        self.assertTrue(_position_history_is_partial_close(collapsed_items[1]))
        self.assertEqual(_position_history_incremental_close_total(collapsed_items[1]), Decimal("223"))

    def test_serialize_strategy_config_snapshot_converts_dynamic_protection_rules(self) -> None:
        config = StrategyConfig(
            inst_id="SOL-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("1"),
            atr_take_multiplier=Decimal("1"),
            order_size=Decimal("0"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            risk_amount=Decimal("4"),
            dynamic_protection_rules=(
                {
                    "trigger_r": 5,
                    "action": "lock_profit",
                    "lock_r": 1,
                    "trail_mode": "step",
                    "trail_every_r": 1,
                    "trail_add_r": 1,
                },
                {
                    "trigger_r": 3,
                    "action": "break_even",
                },
            ),
        )

        snapshot = _serialize_strategy_config_snapshot(config)

        self.assertEqual(snapshot["risk_amount"], "4")
        self.assertEqual(
            snapshot["dynamic_protection_rules"],
            (
                {
                    "trigger_r": 3,
                    "action": "break_even",
                    "lock_r": None,
                    "trail_mode": "none",
                    "trail_every_r": None,
                    "trail_add_r": None,
                },
                {
                    "trigger_r": 5,
                    "action": "lock_profit",
                    "lock_r": 1,
                    "trail_mode": "step",
                    "trail_every_r": 1,
                    "trail_add_r": 1,
                },
            ),
        )
        json.dumps(snapshot)

    def test_ui_split_keeps_parse_positive_int_bound_to_app(self) -> None:
        descriptor = QuantApp.__dict__["_parse_positive_int"]

        self.assertFalse(isinstance(descriptor, staticmethod))
        self.assertEqual(descriptor.__get__(SimpleNamespace(), QuantApp)("2", "field"), 2)

    def test_order_item_from_cache_returns_none_for_invalid_record(self) -> None:
        self.assertIsNone(_order_item_from_cache({"inst_id": "", "created_time": None, "update_time": None}))

    def test_extract_log_field_decimal_parses_leading_number_before_unit_text(self) -> None:
        value = _extract_log_field_decimal(
            "准备挂单 | 数量=39.68张（折合3.968 ETH） | 止损=2288.86",
            "数量",
        )

        self.assertEqual(value, Decimal("39.68"))

    def test_position_history_item_from_cache_returns_none_for_invalid_record(self) -> None:
        self.assertIsNone(_position_history_item_from_cache({"inst_id": "BTC-USDT-SWAP", "update_time": ""}))

    def test_format_trade_order_coin_size_uses_coin_amount(self) -> None:
        order = SimpleNamespace(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            size=Decimal("10"),
            price=Decimal("100000"),
            avg_price=None,
        )
        instruments = {
            "BTC-USDT-SWAP": Instrument(
                inst_id="BTC-USDT-SWAP",
                inst_type="SWAP",
                tick_size=Decimal("0.1"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                state="live",
                ct_val=Decimal("0.01"),
                ct_mult=Decimal("1"),
                ct_val_ccy="BTC",
            )
        }

        text = _format_trade_order_coin_size(order, instruments)  # type: ignore[arg-type]
        self.assertIn("0.1 BTC", text)

    def test_format_trade_order_coin_size_without_instrument_falls_back_to_contracts(self) -> None:
        order = SimpleNamespace(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            size=Decimal("20"),
            price=Decimal("100000"),
            avg_price=None,
        )
        text = _format_trade_order_coin_size(order, {})  # type: ignore[arg-type]
        self.assertIn("20 张", text)

    def test_history_display_amount_futures_without_instrument_prefers_coin_amount(self) -> None:
        amount, currency = _history_display_amount(
            inst_id="BTC-USDC-241227",
            inst_type="FUTURES",
            size=Decimal("100"),
            reference_price=Decimal("25000"),
            instruments={},
        )
        self.assertEqual(currency, "BTC")
        self.assertEqual(amount, Decimal("0.004"))

    def test_history_display_amount_doge_swap_without_instrument_uses_contract_value(self) -> None:
        amount, currency = _history_display_amount(
            inst_id="DOGE-USDT-SWAP",
            inst_type="SWAP",
            size=Decimal("3.84"),
            reference_price=Decimal("0.07251"),
            instruments={},
            use_swap_contract_fallback=True,
        )

        self.assertEqual(currency, "DOGE")
        self.assertEqual(amount, Decimal("3840"))

    def test_build_app_restart_command_uses_script_and_data_dir_when_not_frozen(self) -> None:
        command = _build_app_restart_command(
            executable=r"C:\Python311\python.exe",
            argv0=r"D:\qqokx\main.py",
            frozen=False,
            data_dir=r"D:\qqokx_data",
        )

        self.assertEqual(
            [
                str(Path(r"C:\Python311\python.exe").resolve()),
                str(Path(r"D:\qqokx\main.py").resolve()),
                "--data-dir",
                str(Path(r"D:\qqokx_data").resolve()),
            ],
            command,
        )

    def test_upgrade_launch_manager_defaults_to_none_in_dev_mode(self) -> None:
        self.assertEqual(UPGRADE_LAUNCH_MODE_NONE, UpgradeLaunchManager.default_mode(frozen=False))

    def test_upgrade_launch_manager_defaults_to_auto_in_frozen_mode(self) -> None:
        self.assertEqual(UPGRADE_LAUNCH_MODE_AUTO, UpgradeLaunchManager.default_mode(frozen=True))

    def test_upgrade_launch_manager_resolves_directory_to_qqokx_exe(self) -> None:
        with TemporaryDirectory() as temp_dir:
            target_dir = Path(temp_dir) / "正式版"
            target_dir.mkdir()
            target_exe = target_dir / "qqokx.exe"
            target_exe.write_text("", encoding="utf-8")

            plan = UpgradeLaunchManager.build_plan(
                mode=UPGRADE_LAUNCH_MODE_CUSTOM,
                current_version_command=["python", "main.py"],
                current_version_workdir=temp_dir,
                custom_launch_path=str(target_dir),
            )

            self.assertEqual((str(target_exe.resolve()),), plan.command)
            self.assertEqual(str(target_dir.resolve()), plan.working_directory)

    def test_upgrade_launch_manager_none_mode_skips_launch(self) -> None:
        plan = UpgradeLaunchManager.build_plan(
            mode=UPGRADE_LAUNCH_MODE_NONE,
            current_version_command=["python", "main.py"],
            current_version_workdir=r"D:\qqokx",
        )

        self.assertIsNone(plan.command)
        self.assertFalse(plan.should_launch)

    def test_begin_api_switch_refresh_cycle_only_tracks_active_zoom_tab(self) -> None:
        account_window = SimpleNamespace(winfo_exists=lambda: True)
        zoom_window = SimpleNamespace(winfo_exists=lambda: True)
        app = SimpleNamespace(
            root=SimpleNamespace(after_cancel=MagicMock()),
            _api_switch_refresh_clear_job="clear-job",
            _positions_zoom_post_switch_refresh_job="post-job",
            _account_info_window=account_window,
            _positions_zoom_window=zoom_window,
            _api_switch_refresh_step_for_tab=QuantApp._api_switch_refresh_step_for_tab,
            _enqueue_api_switch_refresh_log_once=MagicMock(),
            _refresh_position_switch_status_views=MagicMock(),
        )

        QuantApp._begin_api_switch_refresh_cycle(app, "历史成交")

        self.assertEqual(
            {
                "positions": "pending",
                "account_info": "pending",
                "fills": "pending",
            },
            app._api_switch_refresh_steps,
        )
        self.assertIsNone(app._api_switch_refresh_clear_job)
        self.assertIsNone(app._positions_zoom_post_switch_refresh_job)
        self.assertEqual(2, app.root.after_cancel.call_count)

    def test_api_switch_refresh_badge_text_uses_plain_language(self) -> None:
        app = SimpleNamespace(_api_switch_refresh_steps={"positions": "running", "fills": "pending"})
        self.assertEqual("刷新中", QuantApp._api_switch_refresh_badge_text(app))

        app._api_switch_refresh_steps = {"positions": "done", "fills": "done"}
        self.assertEqual("刷新完成", QuantApp._api_switch_refresh_badge_text(app))

        app._api_switch_refresh_steps = {"positions": "failed", "fills": "done"}
        self.assertEqual("刷新异常", QuantApp._api_switch_refresh_badge_text(app))

        app._api_switch_refresh_steps = {"positions": "pending", "fills": "pending"}
        self.assertEqual("准备刷新", QuantApp._api_switch_refresh_badge_text(app))

    def test_refresh_account_views_after_switch_skips_background_history_fanout(self) -> None:
        zoom_window = SimpleNamespace(winfo_exists=lambda: True)
        app = SimpleNamespace(
            position_tree=object(),
            _positions_zoom_window=zoom_window,
            _account_info_window=None,
            _positions_zoom_active_tab_label=lambda: "历史成交",
            _begin_api_switch_refresh_cycle=MagicMock(),
            _set_api_switch_refresh_hint=MagicMock(),
            _load_local_history_cache=MagicMock(),
            refresh_positions=MagicMock(),
            refresh_account_info=MagicMock(),
            _schedule_positions_zoom_sync=MagicMock(),
            _refresh_positions_zoom_tab_by_label=MagicMock(),
            _schedule_positions_zoom_remaining_tabs_after_switch=MagicMock(),
        )

        QuantApp._refresh_account_views_after_credential_profile_switch(app)

        app._begin_api_switch_refresh_cycle.assert_called_once_with("历史成交")
        app._refresh_positions_zoom_tab_by_label.assert_called_once_with("历史成交")
        app._schedule_positions_zoom_sync.assert_called_once_with(15)
        app._schedule_positions_zoom_remaining_tabs_after_switch.assert_not_called()

    def test_refresh_positions_zoom_all_only_refreshes_positions_and_active_tab(self) -> None:
        app = SimpleNamespace(
            refresh_positions=MagicMock(),
            _positions_zoom_active_tab_label=MagicMock(return_value="历史成交"),
            _refresh_positions_zoom_tab_by_label=MagicMock(),
        )
        app._refresh_positions_zoom_primary_views = (
            lambda: QuantApp._refresh_positions_zoom_primary_views(app)
        )

        QuantApp._refresh_positions_zoom_all(app)

        app.refresh_positions.assert_called_once_with()
        app._positions_zoom_active_tab_label.assert_called_once_with()
        app._refresh_positions_zoom_tab_by_label.assert_called_once_with("历史成交")

    def test_open_positions_zoom_window_reuses_window_before_active_tab_refresh(self) -> None:
        events: list[tuple[str, tuple[object, ...], dict[str, object]]] = []

        def record(name: str):
            return lambda *args, **kwargs: events.append((name, args, kwargs))

        zoom_window = SimpleNamespace(
            winfo_exists=lambda: True,
            focus_force=record("focus_force"),
        )
        app = SimpleNamespace(
            _positions_zoom_window=zoom_window,
            _schedule_positions_zoom_sync=record("schedule_sync"),
            _load_local_history_cache=record("load_local_history_cache"),
            _refresh_positions_zoom_primary_views=record("refresh_primary_views"),
            _schedule_positions_zoom_active_tab_refresh=record("schedule_active_tab_refresh"),
        )

        QuantApp.open_positions_zoom_window(app)

        self.assertEqual(
            events,
            [
                ("focus_force", (), {}),
                ("schedule_sync", (), {}),
                ("load_local_history_cache", (), {}),
                ("refresh_primary_views", (), {"refresh_active_tab": False}),
                ("schedule_active_tab_refresh", (), {}),
            ],
        )

    def test_build_position_ticker_map_uses_bulk_ticker_queries(self) -> None:
        option = OkxPosition(
            inst_id="BTC-USD-260626-70000-C",
            inst_type="OPTION",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("1"),
            avail_position=Decimal("1"),
            avg_price=Decimal("0.01"),
            mark_price=Decimal("0.02"),
            unrealized_pnl=Decimal("0.1"),
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy="BTC",
            last_price=Decimal("0.02"),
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
        swap = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("1"),
            avail_position=Decimal("1"),
            avg_price=Decimal("2500"),
            mark_price=Decimal("2501"),
            unrealized_pnl=Decimal("1"),
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy="USDT",
            last_price=Decimal("2501"),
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
        client = SimpleNamespace(
            get_tickers=MagicMock(
                side_effect=lambda inst_type, **kwargs: [
                    SimpleNamespace(inst_id="BTC-USD-260626-70000-C"),
                ]
                if inst_type == "OPTION"
                else [SimpleNamespace(inst_id="ETH-USDT-SWAP")]
            )
        )

        result = _build_position_ticker_map(client, [option, swap])

        self.assertEqual({"BTC-USD-260626-70000-C", "ETH-USDT-SWAP"}, set(result.keys()))
        self.assertEqual(2, client.get_tickers.call_count)

    def test_apply_positions_keeps_existing_enrichment_until_background_finishes(self) -> None:
        app = SimpleNamespace(
            _positions_refreshing=True,
            _mark_api_switch_refresh_step=MagicMock(),
            _latest_positions=[],
            _positions_context_note=None,
            _positions_ws_cache_note="",
            _positions_last_refresh_at=None,
            _positions_effective_environment=None,
            _positions_context_profile_name="",
            _current_credential_profile=lambda: "moni",
            _positions_refresh_health=RefreshHealthState("持仓"),
            _refresh_all_refresh_badges=MagicMock(),
            _upl_usdt_prices={"USDT": Decimal("1")},
            _position_instruments={"ETH-USDT-SWAP": Instrument(inst_id="ETH-USDT-SWAP", inst_type="SWAP", tick_size=Decimal("0.1"), lot_size=Decimal("1"), min_size=Decimal("1"), state="live")},
            _position_tickers={"ETH-USDT-SWAP": SimpleNamespace(inst_id="ETH-USDT-SWAP")},
            _positions_snapshot_by_profile={},
            _sync_position_note_state_for_positions=MagicMock(),
            _render_positions_view=MagicMock(),
            _refresh_session_live_pnl_cache=MagicMock(),
            sessions={},
            _refresh_running_session_summary=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
            _start_positions_enrichment_refresh=MagicMock(),
            _drain_pending_positions_refresh_request=MagicMock(),
        )
        position = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("1"),
            avail_position=Decimal("1"),
            avg_price=Decimal("2500"),
            mark_price=Decimal("2501"),
            unrealized_pnl=Decimal("1"),
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy="USDT",
            last_price=Decimal("2501"),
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

        QuantApp._apply_positions(
            app,
            [position],
            effective_environment="demo",
            credential_profile_name="moni",
            refresh_generation=3,
        )

        self.assertEqual({"USDT": Decimal("1")}, app._upl_usdt_prices)
        self.assertIn("ETH-USDT-SWAP", app._position_instruments)
        self.assertIn("ETH-USDT-SWAP", app._position_tickers)
        app._start_positions_enrichment_refresh.assert_called_once()

    def test_notification_snapshot_persists_upgrade_launch_settings(self) -> None:
        with TemporaryDirectory() as temp_dir:
            target = Path(temp_dir) / "settings.json"
            save_notification_snapshot(
                environment_label="模拟盘 demo",
                trade_mode_label="全仓 cross",
                position_mode_label="净持仓 net",
                trigger_type_label="标记价格 mark",
                enabled=False,
                smtp_host="",
                smtp_port=465,
                smtp_username="",
                smtp_password="",
                sender_email="",
                recipient_emails="",
                api_sender_email_overrides={},
                use_ssl=True,
                notify_trade_fills=True,
                notify_signals=True,
                notify_errors=True,
                upgrade_launch_mode=UPGRADE_LAUNCH_MODE_CUSTOM,
                upgrade_custom_launch_path=r"D:\QQOKX\正式版\qqokx.exe",
                path=target,
            )

            snapshot = load_notification_snapshot(target)

            self.assertEqual(UPGRADE_LAUNCH_MODE_CUSTOM, snapshot["upgrade_launch_mode"])
            self.assertEqual(r"D:\QQOKX\正式版\qqokx.exe", snapshot["upgrade_custom_launch_path"])

    def test_app_restart_workdir_uses_script_parent_when_not_frozen(self) -> None:
        workdir = _app_restart_workdir(argv0=r"D:\qqokx\main.py", frozen=False)

        self.assertEqual(str(Path(r"D:\qqokx").resolve()), workdir)

    def test_build_upgrade_confirmation_message_includes_migration_counts(self) -> None:
        message = _build_upgrade_confirmation_message(
            running_count=3,
            migratable_count=2,
            unsupported_count=1,
            data_dir=r"D:\qqokx_data",
        )

        self.assertIn("新版本代码已经覆盖", message)
        self.assertIn("当前检测到 3 条运行中策略", message)
        self.assertIn("可自动迁移：2 条", message)
        self.assertIn("不支持自动迁移：1 条", message)
        self.assertIn("升级后会继续等待下一次新信号，并按正常逻辑执行", message)
        self.assertIn("升级或重启期间错过的旧信号不会补追", message)
        self.assertIn("signal_only，升级后只恢复信号观察/通知，不会下单", message)
        self.assertIn(str(Path(r"D:\qqokx_data").resolve()), message)

    def test_upgrade_launch_settings_help_text_explains_waiting_signal_behavior(self) -> None:
        help_text = _upgrade_launch_settings_help_text()

        self.assertIn("下一次新信号正常执行", help_text)
        self.assertIn("错过的旧信号不会补追", help_text)
        self.assertIn("signal_only 只恢复信号观察/通知，不会下单", help_text)
        self.assertIn("需要手动启动新版本", help_text)

    def test_build_upgrade_confirmation_message_always_includes_upgrade_rules(self) -> None:
        message = _build_upgrade_confirmation_message(
            running_count=0,
            migratable_count=0,
            unsupported_count=0,
            data_dir=r"D:\qqokx_data",
        )

        self.assertIn("升级后会继续等待下一次新信号，并按正常逻辑执行", message)
        self.assertIn("升级或重启期间错过的旧信号不会补追", message)
        self.assertIn("signal_only，升级后只恢复信号观察/通知，不会下单", message)

    def test_merge_history_cache_records_prefers_remote_duplicates(self) -> None:
        local_records = [
            {"order_id": "1001", "inst_id": "BTC-USDT-SWAP", "state": "live"},
            {"order_id": "1002", "inst_id": "BTC-USDT-SWAP", "state": "filled"},
        ]
        remote_records = [
            {"order_id": "1001", "inst_id": "BTC-USDT-SWAP", "state": "canceled"},
            {"order_id": "1003", "inst_id": "ETH-USDT-SWAP", "state": "live"},
        ]
        merged = _merge_history_cache_records(local_records, remote_records, ("order_id", "inst_id"))
        merged_by_key = {(item["order_id"], item["inst_id"]): item for item in merged}
        self.assertEqual(len(merged), 3)
        self.assertEqual(merged_by_key[("1001", "BTC-USDT-SWAP")]["state"], "canceled")
        self.assertEqual(merged_by_key[("1002", "BTC-USDT-SWAP")]["state"], "filled")
        self.assertEqual(merged_by_key[("1003", "ETH-USDT-SWAP")]["state"], "live")




    def test_format_network_error_message_read_timeout(self) -> None:
        self.assertEqual(
            _format_network_error_message("The read operation timed out"),
            "\u7f51\u7edc\u8bfb\u53d6\u8d85\u65f6\uff0c\u8bf7\u7a0d\u540e\u91cd\u8bd5\u3002",
        )

    def test_format_network_error_message_handshake_timeout(self) -> None:
        self.assertEqual(
            _format_network_error_message("_ssl.c:983: The handshake operation timed out"),
            "\u7f51\u7edc\u63e1\u624b\u8d85\u65f6\uff0c\u8bf7\u7a0d\u540e\u91cd\u8bd5\u3002",
        )

    def test_format_network_error_message_remote_end_closed(self) -> None:
        self.assertEqual(
            _format_network_error_message("Remote end closed connection without response"),
            "\u4ea4\u6613\u6240\u63d0\u524d\u65ad\u5f00\u8fde\u63a5\uff0c\u8bf7\u7a0d\u540e\u91cd\u8bd5\u3002",
        )

    def test_format_okx_ms_timestamp_supports_second_and_microsecond(self) -> None:
        self.assertEqual(
            _format_okx_ms_timestamp(1710976500),
            _format_okx_ms_timestamp(1710976500000),
        )
        self.assertEqual(
            _format_okx_ms_timestamp(1710976500000000),
            _format_okx_ms_timestamp(1710976500000),
        )

    def test_format_okx_ms_timestamp_filters_implausible_old_time(self) -> None:
        self.assertEqual(_format_okx_ms_timestamp(1080000000000), "-")

    def test_format_network_error_message_summarizes_cloudflare_html_502(self) -> None:
        message = """
HTTP 502: <!DOCTYPE html>
<html lang="en-US">
<head><title>okx.com | 502: Bad gateway</title></head>
<body>
<span class="code-label">Error code 502</span>
<span class="leading-1.3 text-2xl text-red-error">Error</span>
<span class="cf-footer-item sm:block sm:mb-1">Cloudflare Ray ID: <strong class="font-semibold">9edcdbc80bb66da2</strong></span>
</body>
</html>
"""
        summary = _format_network_error_message(message)
        self.assertIn("HTTP 502", summary)
        self.assertIn("OKX\u6e90\u7ad9\u5f02\u5e38", summary)
        self.assertIn("RayID=9edcdbc80bb66da2", summary)
        self.assertNotIn("<!DOCTYPE html>", summary)

    def test_coerce_log_file_path_returns_none_for_blank_value(self) -> None:
        self.assertIsNone(_coerce_log_file_path("   "))

    def test_coerce_log_file_path_returns_path_for_non_blank_value(self) -> None:
        self.assertEqual(
            _coerce_log_file_path(r"D:\qqokx\logs\strategy_sessions\2026-04-17\session.log"),
            Path(r"D:\qqokx\logs\strategy_sessions\2026-04-17\session.log"),
        )

    def test_build_fixed_order_size_hint_text_for_swap_includes_contract_examples(self) -> None:
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
            ct_val=Decimal("0.1"),
            ct_mult=Decimal("1"),
            ct_val_ccy="ETH",
        )

        hint = _build_fixed_order_size_hint_text("ETH-USDT-SWAP", instrument)

        self.assertIn("不是USDT", hint)
        self.assertIn("风险金", hint)
        self.assertIn("1=0.1 ETH", hint)
        self.assertIn("10=1 ETH", hint)
        self.assertIn("最小步长=0.01", hint)

    def test_build_fixed_order_size_hint_text_without_instrument_falls_back_to_symbol_only(self) -> None:
        hint = _build_fixed_order_size_hint_text("SOL-USDT-SWAP", None)

        self.assertIn("SOL-USDT-SWAP", hint)
        self.assertIn("不是USDT", hint)

    def test_build_minimum_order_risk_hint_text_for_swap_under_threshold(self) -> None:
        instrument = Instrument(
            inst_id="BNB-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.001"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
            ct_val=Decimal("0.01"),
            ct_mult=Decimal("1"),
            ct_val_ccy="BNB",
        )

        hint = _build_minimum_order_risk_hint_text(
            inst_id="BNB-USDT-SWAP",
            instrument=instrument,
            risk_amount_raw="0.2",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
            signal_mode="short_only",
            minimum_risk_amount=Decimal("0.5"),
            note="按当前止损距离估算。",
        )

        self.assertEqual(hint, "回测参考：BNB-USDT-SWAP 建议 30U，最佳 90U。")

    def test_build_minimum_order_risk_hint_text_without_instrument_shows_loading(self) -> None:
        hint = _build_minimum_order_risk_hint_text(
            inst_id="ETH-USDT-SWAP",
            instrument=None,
            risk_amount_raw="",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            signal_mode="long_only",
        )

        self.assertEqual(hint, "回测参考：ETH-USDT-SWAP 建议 1U，最佳 2U。")

    def test_build_minimum_order_risk_hint_text_uses_backtest_value_for_doge(self) -> None:
        hint = _build_minimum_order_risk_hint_text(
            inst_id="DOGE-USDT-SWAP",
            instrument=None,
            risk_amount_raw="",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            signal_mode="long_only",
        )

        self.assertEqual(hint, "回测参考：DOGE-USDT-SWAP 建议 0.001U。")

    def test_build_order_size_mode_hint_text_prefers_risk_amount_when_present(self) -> None:
        self.assertEqual(
            _build_order_size_mode_hint_text("10", "1"),
            "当前模式：风险金优先，固定数量仅作备用。",
        )

    def test_build_order_size_mode_hint_text_switches_to_fixed_quantity_when_risk_blank(self) -> None:
        self.assertEqual(
            _build_order_size_mode_hint_text("", "1"),
            "当前模式：若风险金留空，将按固定数量下单。",
        )

    def test_find_instrument_for_fixed_order_size_hint_uses_local_cache(self) -> None:
        instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        app = SimpleNamespace(
            _fixed_order_size_hint_instrument_cache={"ETH-USDT-SWAP": instrument},
            instruments=[],
            _position_instruments={},
            _ensure_fixed_order_size_hint_instrument_async=MagicMock(),
        )

        found = QuantApp._find_instrument_for_fixed_order_size_hint(app, "ETH-USDT-SWAP")

        self.assertIs(found, instrument)
        app._ensure_fixed_order_size_hint_instrument_async.assert_not_called()

    def test_find_instrument_for_fixed_order_size_hint_defers_missing_fetch_async(self) -> None:
        app = SimpleNamespace(
            _fixed_order_size_hint_instrument_cache={},
            instruments=[],
            _position_instruments={},
            _ensure_fixed_order_size_hint_instrument_async=MagicMock(),
        )

        found = QuantApp._find_instrument_for_fixed_order_size_hint(
            app,
            "ETH-USDT-SWAP",
            fetch_if_missing=True,
        )

        self.assertIsNone(found)
        app._ensure_fixed_order_size_hint_instrument_async.assert_called_once_with("ETH-USDT-SWAP")

    def test_build_strategy_start_confirmation_message_includes_parameter_explanations(self) -> None:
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
            risk_amount=Decimal("20"),
            tp_sl_mode="exchange",
            entry_side_mode="follow_signal",
            run_mode="trade",
            take_profit_mode="dynamic",
            max_entries_per_trend=1,
            entry_reference_ema_period=21,
            dynamic_two_r_break_even=True,
            dynamic_fee_offset_enabled=True,
            startup_chase_current_signal=True,
            startup_chase_window_seconds=0,
            time_stop_break_even_enabled=False,
            time_stop_break_even_bars=0,
        )
        instrument = Instrument(
            inst_id="BTC-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
            ct_val=Decimal("0.01"),
            ct_mult=Decimal("1"),
            ct_val_ccy="BTC",
        )

        message = _build_strategy_start_confirmation_message(
            strategy_name="EMA 动态委托做多",
            rule_description="当快线高于慢线时，等待回踩后挂单。",
            strategy_symbol="BTC-USDT-SWAP",
            config=config,
            run_mode_label="交易并下单",
            environment_label="模拟盘 demo",
            trade_mode_label="全仓 cross",
            position_mode_label="净持仓 net",
            signal_mode_label="只做多",
            entry_side_mode_label="跟随信号",
            tp_sl_mode_label="OKX 托管（仅同标的永续）",
            trigger_type_label="标记价格 mark",
            take_profit_mode_label="动态止盈",
            risk_value="20",
            fixed_size="1",
            custom_trigger_symbol="",
            instrument=instrument,
            api_label="demo-api-1",
            api_environment_label="模拟盘 demo",
        )

        self.assertIn("基础信息：", message)
        self.assertIn("API：demo-api-1", message)
        self.assertIn("API环境：模拟盘 demo", message)
        self.assertIn("策略环境：模拟盘 demo", message)
        self.assertIn("环境状态：一致", message)
        self.assertIn("信号方向：只做多（只接收多头信号）", message)
        self.assertIn("下单方向模式：跟随信号（多头买入，空头卖出）", message)
        self.assertIn("止损 ATR 倍数：2（止损距离 = 2 × ATR）", message)
        self.assertIn("止盈 ATR 倍数：4（当前为动态止盈，初始不直接挂止盈）", message)
        self.assertIn("风险金：20（按止损距离反推仓位）", message)
        self.assertIn("固定数量：1（OKX 下单数量 sz；当前已填写风险金，仅作备用；BTC-USDT-SWAP 下 1=0.01 BTC）", message)
        self.assertIn("回测参考：建议 10U，最佳 15U", message)
        self.assertIn("启动追单窗口：关闭（启动不追老信号，只等新波）", message)
        self.assertIn("追当前信号：开启（导入启动时若当前信号仍有效，本次直接接管）", message)

    def test_build_strategy_start_confirmation_message_shows_dynamic_rule_list(self) -> None:
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            trend_ema_period=55,
            atr_period=10,
            atr_stop_multiplier=Decimal("1.5"),
            atr_take_multiplier=Decimal("1.5"),
            order_size=Decimal("0"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="live",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            risk_amount=Decimal("10"),
            tp_sl_mode="exchange",
            entry_side_mode="follow_signal",
            run_mode="trade",
            take_profit_mode="dynamic",
            max_entries_per_trend=3,
            entry_reference_ema_period=55,
            dynamic_two_r_break_even=True,
            dynamic_break_even_trigger_r=1,
            dynamic_fee_offset_enabled=True,
            dynamic_protection_rules=(
                {"trigger_r": 1, "action": "break_even", "lock_r": None, "trail_mode": "none", "trail_every_r": None, "trail_add_r": None},
                {"trigger_r": 4, "action": "lock_profit", "lock_r": 1, "trail_mode": "step", "trail_every_r": 1, "trail_add_r": 1},
                {"trigger_r": 11, "action": "lock_profit", "lock_r": 10, "trail_mode": "step", "trail_every_r": 1, "trail_add_r": 1},
            ),
            startup_chase_current_signal=False,
            startup_chase_window_seconds=0,
            time_stop_break_even_enabled=False,
            time_stop_break_even_bars=0,
            trend_ema_close_exit_after_trigger_r_enabled=False,
            trend_ema_close_exit_after_trigger_r=5,
        )

        message = _build_strategy_start_confirmation_message(
            strategy_name="EMA 动态委托做多",
            rule_description="当快线高于慢线时，等待回踩后挂单。",
            strategy_symbol="ETH-USDT-SWAP",
            config=config,
            run_mode_label="交易并下单",
            environment_label="实盘 live",
            trade_mode_label="全仓 cross",
            position_mode_label="净持仓 net",
            signal_mode_label="只做多",
            entry_side_mode_label="跟随信号",
            tp_sl_mode_label="OKX 托管（仅同标的永续）",
            trigger_type_label="标记价格 mark",
            take_profit_mode_label="动态止盈",
            risk_value="10",
            fixed_size="-",
            custom_trigger_symbol="",
            instrument=None,
            api_label="live-api-1",
            api_environment_label="模拟盘 demo",
        )

        self.assertIn("API环境：模拟盘 demo", message)
        self.assertIn("策略环境：实盘 live", message)
        self.assertIn("环境状态：不一致（将阻止启动）", message)
        self.assertIn("挂单参考线：EMA55（挂单价格锚点）", message)
        self.assertIn("每波最多开仓次数：3（同一波最多允许开仓的次数）", message)
        self.assertIn("动态保护规则：1R -> 保本 + 双向手续费", message)
        self.assertIn("4R -> 锁 1R + 双向手续费；之后每 1R 再上移 1R", message)
        self.assertIn("11R -> 锁 10R + 双向手续费；之后每 1R 再上移 1R", message)
        self.assertIn("趋势EMA离场：关闭（当前触发R 设为 5）", message)

    def test_build_launch_parameter_hint_text_for_dynamic_take_profit(self) -> None:
        hint = _build_launch_parameter_hint_text(
            stop_atr_raw="2",
            take_atr_raw="4",
            take_profit_mode_label="动态止盈",
            max_entries_raw="1",
            startup_chase_window_raw="0",
        )

        self.assertIn("止损ATR倍数：2=止损距离是 2×ATR。", hint)
        self.assertIn("动态止盈下不用于初始挂止盈", hint)
        self.assertIn("每波最多开仓次数：1=同一波最多开 1 次。", hint)
        self.assertIn("启动追单窗口：0=启动不追老信号", hint)

    def test_build_launch_parameter_hint_text_startup_chase_duration_phrase(self) -> None:
        hint = _build_launch_parameter_hint_text(
            stop_atr_raw="2",
            take_atr_raw="4",
            take_profit_mode_label="动态止盈",
            max_entries_raw="1",
            startup_chase_window_raw="5m",
        )
        self.assertIn("等价 300 秒", hint)
        self.assertIn("5分", hint)

    def test_build_trend_parameter_hint_text_for_dynamic_strategy(self) -> None:
        hint = _build_trend_parameter_hint_text(
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            ema_type_raw="EMA",
            ema_period_raw="21",
            trend_ema_type_raw="EMA",
            trend_ema_period_raw="55",
            big_ema_period_raw="233",
            entry_reference_ema_type_raw="EMA",
            entry_reference_ema_period_raw="0",
        )

        self.assertIn("EMA21", hint)
        self.assertIn("EMA55", hint)
        self.assertIn("EMA21", hint)

    def test_build_trend_parameter_hint_text_for_dynamic_mtf_strategy_includes_filter(self) -> None:
        hint = _build_trend_parameter_hint_text(
            strategy_id=STRATEGY_DYNAMIC_MTF_LONG_ID,
            ema_type_raw="EMA",
            ema_period_raw="21",
            trend_ema_type_raw="EMA",
            trend_ema_period_raw="55",
            big_ema_period_raw="233",
            entry_reference_ema_type_raw="EMA",
            entry_reference_ema_period_raw="55",
            mtf_filter_bar_raw="4H",
            mtf_filter_fast_ema_period_raw="21",
            mtf_filter_slow_ema_period_raw="55",
        )

        self.assertIn("高周期过滤：4H EMA21/EMA55", hint)
        self.assertIn("只决定是否允许低周期新开仓", hint)

    def test_build_dynamic_protection_hint_text_for_enabled_dynamic_mode(self) -> None:
        hint = _build_dynamic_protection_hint_text(
            take_profit_mode_label="动态止盈",
            dynamic_two_r_break_even_enabled=True,
            dynamic_fee_offset_enabled=True,
            time_stop_break_even_enabled=False,
            time_stop_break_even_bars_raw="10",
        )

        self.assertIn("2R保本：开启", hint)
        self.assertIn("首档触发R：固定为 2。", hint)
        self.assertIn("手续费偏移：开启", hint)
        self.assertIn("时间保本：关闭（当前设定 10 根", hint)

    def test_build_dynamic_protection_hint_text_for_enabled_dynamic_mode(self) -> None:
        hint = _build_dynamic_protection_hint_text(
            take_profit_mode_label="动态止盈",
            dynamic_two_r_break_even_enabled=True,
            dynamic_fee_offset_enabled=True,
            time_stop_break_even_enabled=False,
            time_stop_break_even_bars_raw="10",
        )

        self.assertIn("2R保本：开启", hint)
        self.assertIn("首档触发R：固定为 2。", hint)
        self.assertIn("手续费偏移：开启", hint)
        self.assertIn("时间保本：关闭（当前设定 10 根", hint)

    def test_build_dynamic_protection_hint_text_for_custom_first_lock(self) -> None:
        hint = _build_dynamic_protection_hint_text(
            take_profit_mode_label="动态止盈",
            dynamic_two_r_break_even_enabled=True,
            break_even_trigger_r_raw="3",
            trailing_start_r_raw="3",
            first_lock_r_raw="1",
            trailing_step_r_raw="1",
            break_even_trigger_r_configurable=True,
            dynamic_fee_offset_enabled=True,
            time_stop_break_even_enabled=False,
            time_stop_break_even_bars_raw="0",
        )

        self.assertIn("保本触发R：3；移动止盈触发R：3；首档锁盈R：1；移动步长R：1。", hint)
        self.assertIn("到 3R 后先锁 1R，到 4R 后上移到 2R", hint)

    def test_build_normal_strategy_book_summary_filters_out_trader_history(self) -> None:
        history_records = [
            StrategyHistoryRecord(
                record_id="R-ordinary",
                session_id="S01",
                api_name="moni",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA 动态委托做多",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                status="已停止",
                started_at=datetime(2026, 4, 26, 8, 0, 0),
                config_snapshot={"run_mode": "trade", "bar": "1m"},
            ),
            StrategyHistoryRecord(
                record_id="R-trader",
                session_id="S02",
                api_name="moni",
                strategy_id="ema_dynamic_short",
                strategy_name="EMA 动态委托做空",
                symbol="SOL-USDT-SWAP",
                direction_label="只做空",
                run_mode_label="交易并下单",
                status="已停止",
                started_at=datetime(2026, 4, 26, 8, 5, 0),
                config_snapshot={"run_mode": "trade", "bar": "1m", "trader_virtual_stop_loss": True},
            ),
        ]
        ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="L-ordinary",
                history_record_id="R-ordinary",
                session_id="S01",
                api_name="moni",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA 动态委托做多",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                environment="demo",
                closed_at=datetime(2026, 4, 26, 9, 0, 0),
                net_pnl=Decimal("1.25"),
                gross_pnl=Decimal("1.50"),
                entry_fee=Decimal("0.10"),
                exit_fee=Decimal("0.10"),
            ),
            StrategyTradeLedgerRecord(
                record_id="L-trader",
                history_record_id="R-trader",
                session_id="S02",
                api_name="moni",
                strategy_id="ema_dynamic_short",
                strategy_name="EMA 动态委托做空",
                symbol="SOL-USDT-SWAP",
                direction_label="只做空",
                run_mode_label="交易并下单",
                environment="demo",
                closed_at=datetime(2026, 4, 26, 9, 5, 0),
                net_pnl=Decimal("-0.50"),
            ),
        ]

        summary = _build_normal_strategy_book_summary(ledger_records, history_records)

        self.assertIsInstance(summary, NormalStrategyBookSummary)
        self.assertEqual(summary.strategy_count, 1)
        self.assertEqual(summary.history_count, 1)
        self.assertEqual(summary.trade_count, 1)
        self.assertEqual(summary.win_count, 1)
        self.assertEqual(summary.loss_count, 0)
        self.assertEqual(summary.net_pnl_total, Decimal("1.25"))

    def test_build_normal_strategy_book_group_rows_aggregates_by_api_symbol_bar_and_direction(self) -> None:
        history_records = [
            StrategyHistoryRecord(
                record_id="R01",
                session_id="S01",
                api_name="apiA",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA 动态委托做多",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                status="已停止",
                started_at=datetime(2026, 4, 26, 8, 0, 0),
                config_snapshot={"run_mode": "trade", "bar": "15m"},
            )
        ]
        ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="L01",
                history_record_id="R01",
                session_id="S01",
                api_name="apiA",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA 动态委托做多",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                environment="demo",
                closed_at=datetime(2026, 4, 26, 9, 0, 0),
                net_pnl=Decimal("1.00"),
                gross_pnl=Decimal("1.20"),
                entry_fee=Decimal("0.10"),
                exit_fee=Decimal("0.10"),
            ),
            StrategyTradeLedgerRecord(
                record_id="L02",
                history_record_id="R01",
                session_id="S01",
                api_name="apiA",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA 动态委托做多",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                environment="demo",
                closed_at=datetime(2026, 4, 26, 10, 0, 0),
                net_pnl=Decimal("-0.40"),
                gross_pnl=Decimal("-0.20"),
                entry_fee=Decimal("0.10"),
                exit_fee=Decimal("0.10"),
            ),
        ]

        rows = _build_normal_strategy_book_group_rows(ledger_records, history_records)

        self.assertEqual(len(rows), 1)
        row_id, values = rows[0]
        self.assertEqual(row_id, "apiA||-||EMA 动态委托做多||ETH-USDT-SWAP||15m||只做多")
        self.assertEqual(values[0], "apiA")
        self.assertEqual(values[1], "-")
        self.assertEqual(values[4], "15m")
        self.assertEqual(values[7], 2)
        self.assertEqual(values[8], 1)
        self.assertEqual(values[9], 1)
        self.assertEqual(values[10], "50%")
        self.assertEqual(values[14], "+0.60")

    def test_build_normal_strategy_book_ledger_rows_keep_close_order(self) -> None:
        history_records = [
            StrategyHistoryRecord(
                record_id="R01",
                session_id="S01",
                api_name="apiA",
                strategy_id="ema_dynamic_short",
                strategy_name="EMA 动态委托做空",
                symbol="BTC-USDT-SWAP",
                direction_label="只做空",
                run_mode_label="交易并下单",
                status="已停止",
                started_at=datetime(2026, 4, 26, 7, 0, 0),
                config_snapshot={"run_mode": "trade", "bar": "4H"},
            )
        ]
        ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="L01",
                history_record_id="R01",
                session_id="S01",
                api_name="apiA",
                strategy_id="ema_dynamic_short",
                strategy_name="EMA 动态委托做空",
                symbol="BTC-USDT-SWAP",
                direction_label="只做空",
                run_mode_label="交易并下单",
                environment="demo",
                opened_at=datetime(2026, 4, 26, 7, 30, 0),
                closed_at=datetime(2026, 4, 26, 8, 30, 0),
                entry_price=Decimal("90000"),
                exit_price=Decimal("88000"),
                size=Decimal("0.01"),
                gross_pnl=Decimal("20"),
                entry_fee=Decimal("1"),
                exit_fee=Decimal("1"),
                funding_fee=Decimal("0.50"),
                net_pnl=Decimal("18.50"),
                close_reason="ATR 止盈",
            )
        ]

        rows = _build_normal_strategy_book_ledger_rows(ledger_records, history_records)

        self.assertEqual(len(rows), 1)
        row_id, values = rows[0]
        self.assertEqual(row_id, "L01")
        self.assertEqual(values[2], "-")
        self.assertEqual(values[3], "EMA 动态委托做空")
        self.assertEqual(values[5], "4H")
        self.assertEqual(values[6], "只做空")
        self.assertEqual(values[13], "+20.00")
        self.assertEqual(values[14], "+2.00")
        self.assertEqual(values[15], "+0.50")
        self.assertEqual(values[16], "+18.50")

    def test_build_normal_strategy_book_filter_options_include_trader_and_status(self) -> None:
        history_records = [
            StrategyHistoryRecord(
                record_id="R01",
                session_id="S01",
                api_name="apiA",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA Long",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                status="已停止",
                started_at=datetime(2026, 4, 26, 8, 0, 0),
                config_snapshot={"run_mode": "trade", "bar": "15m", "trader_id": "T008"},
            )
        ]
        ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="L01",
                history_record_id="R01",
                session_id="S01",
                api_name="apiA",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA Long",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                environment="demo",
                closed_at=datetime(2026, 4, 26, 9, 0, 0),
                net_pnl=Decimal("1.00"),
            )
        ]

        options = _build_normal_strategy_book_filter_options(ledger_records, history_records)

        self.assertIn("全部交易员", options["trader_label"])
        self.assertIn("T008", options["trader_label"])
        self.assertIn("全部状态", options["status"])
        self.assertIn("已停止", options["status"])

    def test_build_normal_strategy_book_rows_respect_filters(self) -> None:
        history_records = [
            StrategyHistoryRecord(
                record_id="R01",
                session_id="S01",
                api_name="apiA",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA Long",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                status="已停止",
                started_at=datetime(2026, 4, 26, 8, 0, 0),
                config_snapshot={"run_mode": "trade", "bar": "15m", "trader_id": "T001"},
            ),
            StrategyHistoryRecord(
                record_id="R02",
                session_id="S02",
                api_name="apiB",
                strategy_id="ema_dynamic_short",
                strategy_name="EMA Short",
                symbol="BTC-USDT-SWAP",
                direction_label="只做空",
                run_mode_label="交易并下单",
                status="运行中",
                started_at=datetime(2026, 4, 26, 8, 10, 0),
                config_snapshot={"run_mode": "trade", "bar": "1H"},
            ),
        ]
        ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="L01",
                history_record_id="R01",
                session_id="S01",
                api_name="apiA",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA Long",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                environment="demo",
                closed_at=datetime(2026, 4, 26, 9, 0, 0),
                net_pnl=Decimal("1.00"),
            ),
            StrategyTradeLedgerRecord(
                record_id="L02",
                history_record_id="R02",
                session_id="S02",
                api_name="apiB",
                strategy_id="ema_dynamic_short",
                strategy_name="EMA Short",
                symbol="BTC-USDT-SWAP",
                direction_label="只做空",
                run_mode_label="交易并下单",
                environment="demo",
                closed_at=datetime(2026, 4, 26, 9, 5, 0),
                net_pnl=Decimal("-0.50"),
            ),
        ]
        filters = NormalStrategyBookFilters(
            api_name="apiA",
            trader_label="T001",
            strategy_name="EMA Long",
            symbol="ETH-USDT-SWAP",
            bar="15m",
            direction_label="只做多",
            status="已停止",
        )

        summary = _build_normal_strategy_book_summary(ledger_records, history_records, filters=filters)
        group_rows = _build_normal_strategy_book_group_rows(ledger_records, history_records, filters=filters)
        ledger_rows = _build_normal_strategy_book_ledger_rows(ledger_records, history_records, filters=filters)

        self.assertEqual(summary.trade_count, 1)
        self.assertEqual(summary.net_pnl_total, Decimal("1.00"))
        self.assertEqual(len(group_rows), 1)
        self.assertEqual(group_rows[0][1][0], "apiA")
        self.assertEqual(group_rows[0][1][1], "T001")
        self.assertEqual(len(ledger_rows), 1)
        self.assertEqual(ledger_rows[0][1][1], "apiA")
        self.assertEqual(ledger_rows[0][1][2], "T001")

    def test_refresh_health_marks_stale_after_three_failures_with_cached_success(self) -> None:
        state = RefreshHealthState("\u6301\u4ed3", last_success_at=datetime(2026, 4, 18, 12, 0, 0))

        _mark_refresh_health_failure(state, "HTTP 502", at=datetime(2026, 4, 18, 12, 0, 10))
        self.assertFalse(_refresh_health_is_stale(state))
        _mark_refresh_health_failure(state, "HTTP 502", at=datetime(2026, 4, 18, 12, 0, 20))
        self.assertFalse(_refresh_health_is_stale(state))
        _mark_refresh_health_failure(state, "HTTP 502", at=datetime(2026, 4, 18, 12, 0, 30))

        self.assertTrue(_refresh_health_is_stale(state))
        self.assertEqual(state.consecutive_failures, 3)
        self.assertEqual(state.last_error_summary, "HTTP 502")
        self.assertEqual(state.stale_since, datetime(2026, 4, 18, 12, 0, 30))

    def test_refresh_health_success_resets_failure_and_stale_flags(self) -> None:
        state = RefreshHealthState(
            "\u5f53\u524d\u59d4\u6258",
            last_success_at=datetime(2026, 4, 18, 12, 0, 0),
            consecutive_failures=3,
            stale_since=datetime(2026, 4, 18, 12, 0, 30),
            last_error_summary="HTTP 502",
        )

        _mark_refresh_health_success(state, at=datetime(2026, 4, 18, 12, 1, 0))

        self.assertFalse(_refresh_health_is_stale(state))
        self.assertEqual(state.last_success_at, datetime(2026, 4, 18, 12, 1, 0))
        self.assertEqual(state.consecutive_failures, 0)
        self.assertIsNone(state.stale_since)
        self.assertIsNone(state.last_error_summary)

    def test_refresh_indicator_badge_text_transitions_from_idle_to_warning_to_stale(self) -> None:
        state = RefreshHealthState("\u6301\u4ed3")
        self.assertEqual(_refresh_indicator_badge_text(state), "\u672a\u8bfb")

        _mark_refresh_health_success(state, at=datetime(2026, 4, 18, 12, 0, 0))
        self.assertEqual(_refresh_indicator_badge_text(state), "\u6b63\u5e38")

        _mark_refresh_health_failure(state, "HTTP 502", at=datetime(2026, 4, 18, 12, 0, 10))
        self.assertEqual(_refresh_indicator_badge_text(state), "\u544a\u8b66 x1")

        _mark_refresh_health_failure(state, "HTTP 502", at=datetime(2026, 4, 18, 12, 0, 20))
        _mark_refresh_health_failure(state, "HTTP 502", at=datetime(2026, 4, 18, 12, 0, 30))
        self.assertEqual(_refresh_indicator_badge_text(state), "\u8fc7\u671f x3")

    def test_infer_session_runtime_status_maps_entry_and_position_phases(self) -> None:
        self.assertEqual(_infer_session_runtime_status("准备挂单 | 方向=LONG"), "开仓监控中")
        self.assertEqual(_infer_session_runtime_status("挂单已提交到 OKX | ordId=1"), "开仓监控中")
        self.assertEqual(_infer_session_runtime_status("准备市价单 | 方向=LONG"), "开仓监控中")
        self.assertEqual(_infer_session_runtime_status("订单已提交到 OKX | ordId=1"), "开仓监控中")
        self.assertEqual(_infer_session_runtime_status("市价单成交 | ordId=1"), "持仓监控中")
        self.assertEqual(_infer_session_runtime_status("开始监控 OKX 动态止损 | 标的=BTC-USDT-SWAP"), "持仓监控中")
        self.assertEqual(_infer_session_runtime_status("当前无法生成挂单 | 趋势未确认"), "等待信号")
        self.assertEqual(_infer_session_runtime_status("当前无信号 | EMA未突破"), "等待信号")
        self.assertEqual(_infer_session_runtime_status("当前无开空信号 | EMA55 斜率未转空"), "等待信号")
        self.assertEqual(_infer_session_runtime_status("当前无开多信号 | EMA55 斜率未转多"), "等待信号")

    def test_start_request_log_does_not_override_worker_status(self) -> None:
        self.assertEqual(_infer_session_runtime_status("已提交启动请求。", "等待信号"), "等待信号")
        self.assertEqual(_infer_session_runtime_status("启动策略 | 信号标的=BTC-USDT-SWAP"), "等待信号")
        self.assertEqual(_infer_session_runtime_status("XZZB B 启动 | 信号周期=1H"), "等待信号")

    def test_infer_session_runtime_status_maps_trader_virtual_stop_messages_to_position_monitoring(self) -> None:
        self.assertEqual(_infer_session_runtime_status("交易员虚拟止损监控启动 | 标的=ETH-USDT-SWAP"), "持仓监控中")
        self.assertEqual(_infer_session_runtime_status("交易员虚拟止损已触发（不平仓） | 当前价=2300"), "持仓监控中")
        self.assertEqual(_infer_session_runtime_status("交易员动态止盈保护价已上移 | 新保护价=2310"), "持仓监控中")

    def test_infer_session_runtime_status_preserves_existing_phase_during_okx_retry(self) -> None:
        self.assertEqual(
            _infer_session_runtime_status("OKX 读取异常，准备重试 | 操作=读取持仓 SWAP", "持仓监控中"),
            "持仓监控中",
        )
        self.assertEqual(
            _infer_session_runtime_status("OKX 读取异常，进入重试 | 操作=读取持仓 SWAP", "持仓监控中"),
            "持仓监控中",
        )

    def test_infer_session_runtime_status_preserves_phase_after_okx_read_recovery(self) -> None:
        self.assertEqual(
            _infer_session_runtime_status("OKX 读取已恢复 | 操作=读取K线 BTC-USDT-SWAP 4H | 第3/8次成功", "持仓监控中"),
            "持仓监控中",
        )

    def test_infer_session_runtime_status_maps_startup_gate_and_round_completion_to_waiting(self) -> None:
        self.assertEqual(_infer_session_runtime_status("启动默认不追老信号 | 方向=LONG"), "等待信号")
        self.assertEqual(_infer_session_runtime_status("启动追单窗口已过期，当前不追单 | 方向=LONG"), "等待信号")
        self.assertEqual(_infer_session_runtime_status("本轮持仓已结束，继续监控下一次信号。"), "等待信号")
        self.assertEqual(
            _infer_session_runtime_status(
                "仓位关闭已确认 | 原开仓ordId=1001 | clOrdId=cl-1001 | 开仓门禁已释放 | 结算归因中 | 开始评估下一次委托",
                "持仓监控中",
            ),
            "等待信号",
        )

    def test_infer_session_runtime_status_maps_startup_chase_current_signal_to_entry_monitoring(self) -> None:
        self.assertEqual(
            _infer_session_runtime_status("启动追当前信号，本次接管当前波段 | 方向=LONG"),
            "开仓监控中",
        )

    def test_record_session_runtime_message_marks_session_for_ui_refresh(self) -> None:
        session = SimpleNamespace(
            session_id="S01",
            runtime_status="启动中",
            last_message="",
            last_message_at=None,
        )
        app = SimpleNamespace(
            sessions={"S01": session},
            _parse_runtime_heartbeat_control_message=lambda _text: None,
            _runtime_heartbeat_label_from_message=lambda _text: None,
            _track_session_trade_runtime=MagicMock(),
        )

        QuantApp._record_session_runtime_message(app, "S01", "当前无开空信号 | EMA55 斜率未转空")

        self.assertEqual(session.runtime_status, "等待信号")
        self.assertEqual(session.last_message, "当前无开空信号 | EMA55 斜率未转空")
        self.assertEqual(app._pending_runtime_session_updates, {"S01"})

    def test_wait_for_session_trade_settlement_releases_after_reconciliation_result(self) -> None:
        trade = SimpleNamespace(round_id="S01-1", reconciliation_started=False)
        session = SimpleNamespace(session_id="S01", active_trade=trade)
        app = SimpleNamespace(sessions={"S01": session})

        def _start_reconciliation(_session, _trade) -> None:  # noqa: ANN001
            QuantApp._publish_session_trade_settlement_result(
                app,
                "S01",
                "S01-1",
                success=True,
            )

        app._start_session_trade_reconciliation = _start_reconciliation
        stop_event = SimpleNamespace(is_set=lambda: False)

        settled = QuantApp._wait_for_session_trade_settlement(app, "S01", stop_event)

        self.assertTrue(settled)
        self.assertTrue(trade.reconciliation_started)

    def test_drain_pending_runtime_session_updates_refreshes_rows_and_selected_details(self) -> None:
        session = SimpleNamespace(session_id="S01")
        app = SimpleNamespace(
            sessions={"S01": session},
            _pending_runtime_session_updates={"S01"},
            _selected_session_detail_session_id="S01",
            _upsert_session_row=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
        )

        QuantApp._drain_pending_runtime_session_updates(app)

        app._upsert_session_row.assert_called_once_with(session)
        app._refresh_selected_session_details.assert_called_once_with()
        self.assertEqual(app._pending_runtime_session_updates, set())

    def test_create_session_engine_carries_email_runtime_context(self) -> None:
        app = SimpleNamespace(
            client=MagicMock(),
            _make_session_logger=lambda *args, **kwargs: (lambda message: None),
            market_data_hub=None,
        )

        engine = QuantApp._create_session_engine(
            app,
            strategy_id="ema_dynamic_order",
            strategy_name="EMA 动态委托做多",
            session_id="S06",
            symbol="ETH-USDT-SWAP",
            api_name="moni",
            log_file_path=None,
            notifier=MagicMock(),
            direction_label="只做多",
            run_mode_label="交易并下单",
            trader_id="T001",
        )

        self.assertEqual(engine._session_id, "S06")
        self.assertEqual(engine._direction_label, "只做多")
        self.assertEqual(engine._run_mode_label, "交易并下单")
        self.assertEqual(engine._trader_id, "T001")

    def test_trade_order_session_role_matches_regular_strategy_order_prefix(self) -> None:
        session = SimpleNamespace(
            session_id="S01",
            strategy_id="ema_dynamic_order",
            strategy_name="EMA 动态委托做多",
        )
        prefix = _session_order_prefixes(session)[0]
        order = SimpleNamespace(
            client_order_id=f"{prefix}ent041816084800001",
            algo_client_order_id="",
        )

        self.assertEqual(_trade_order_session_role(order, session), "ent")
        self.assertTrue(_trade_order_belongs_to_session(order, session))

    def test_trade_order_session_role_matches_protective_algo_order_prefix(self) -> None:
        session = SimpleNamespace(
            session_id="S01",
            strategy_id="ema_dynamic_order",
            strategy_name="EMA 动态委托做多",
        )
        prefix = _session_order_prefixes(session)[0]
        order = SimpleNamespace(
            client_order_id="",
            algo_client_order_id=f"{prefix}slg041816084800001",
        )

        self.assertEqual(_trade_order_session_role(order, session), "slg")
        self.assertTrue(_trade_order_belongs_to_session(order, session))

    def test_trade_order_session_role_matches_new_prefixed_strategy_id(self) -> None:
        session = SimpleNamespace(
            session_id="S233",
            strategy_id="ema_dynamic_order",
            strategy_name="EMA 动态委托做多",
        )
        compact_identity = _session_order_prefixes(session)[1]
        order = SimpleNamespace(
            client_order_id=f"{CUSTOM_ORDER_ID_PREFIX}{compact_identity}ent1234567",
            algo_client_order_id="",
        )

        self.assertEqual(_trade_order_session_role(order, session), "ent")
        self.assertTrue(_trade_order_belongs_to_session(order, session))

    def test_program_owner_recognizes_prefixed_protection_smart_and_fallback_orders(self) -> None:
        protection = SimpleNamespace(
            client_order_id=with_custom_order_id_prefix("ppp1234567890"),
            algo_client_order_id="",
        )
        smart = SimpleNamespace(
            client_order_id=with_custom_order_id_prefix("soabcd123456"),
            algo_client_order_id="",
        )
        fallback = SimpleNamespace(
            client_order_id=with_custom_order_id_prefix("ordabcdef1234567"),
            algo_client_order_id="",
        )

        self.assertEqual(_trade_order_program_owner_label(protection), "风控保护")
        self.assertEqual(_trade_order_program_owner_label(smart), "智能下单")
        self.assertEqual(_trade_order_program_owner_label(fallback), "本程序委托")

    def test_trade_order_session_role_does_not_match_other_session(self) -> None:
        session = SimpleNamespace(
            session_id="S01",
            strategy_id="ema_dynamic_order",
            strategy_name="EMA 动态委托做多",
        )
        other_session = SimpleNamespace(
            session_id="S02",
            strategy_id="ema_dynamic_order",
            strategy_name="EMA 动态委托做多",
        )
        other_prefix = _session_order_prefixes(other_session)[0]
        order = SimpleNamespace(
            client_order_id=f"{other_prefix}ent041816084800001",
            algo_client_order_id="",
        )

        self.assertIsNone(_trade_order_session_role(order, session))
        self.assertFalse(_trade_order_belongs_to_session(order, session))

    def test_strategy_live_chart_pending_entry_prices_deduplicate_same_price_orders(self) -> None:
        app = QuantApp.__new__(QuantApp)
        session = SimpleNamespace(
            session_id="S01",
            strategy_id="ema_dynamic_order",
            strategy_name="EMA dynamic",
        )
        prefix = _session_order_prefixes(session)[0]
        app._latest_pending_orders = [
            SimpleNamespace(
                price=Decimal("101.2"),
                order_price=None,
                trigger_price=None,
                client_order_id=f"{prefix}ent001",
                algo_client_order_id="",
            ),
            SimpleNamespace(
                price=Decimal("101.2"),
                order_price=None,
                trigger_price=None,
                client_order_id=f"{prefix}ent002",
                algo_client_order_id="",
            ),
            SimpleNamespace(
                price=None,
                order_price=Decimal("102.5"),
                trigger_price=None,
                client_order_id=f"{prefix}ent003",
                algo_client_order_id="",
            ),
        ]

        self.assertEqual(
            QuantApp._strategy_live_chart_pending_entry_prices(app, session),
            (Decimal("101.2"), Decimal("102.5")),
        )

    def test_strategy_live_chart_position_avg_price_weights_matching_positions(self) -> None:
        app = QuantApp.__new__(QuantApp)
        refreshed_at = datetime(2026, 4, 26, 12, 0, 0)
        app._positions_snapshot_by_profile = {
            "moni": ProfilePositionSnapshot(
                api_name="moni",
                effective_environment="demo",
                positions=[
                    SimpleNamespace(inst_id="ETH-USDT-SWAP", pos_side="long", position=Decimal("1"), avg_price=Decimal("100")),
                    SimpleNamespace(inst_id="ETH-USDT-SWAP", pos_side="long", position=Decimal("2"), avg_price=Decimal("130")),
                ],
                upl_usdt_prices={},
                refreshed_at=refreshed_at,
            )
        }
        session = SimpleNamespace(
            api_name="moni",
            symbol="ETH-USDT-SWAP",
            config=StrategyConfig(
                inst_id="ETH-USDT-SWAP",
                bar="1H",
                ema_period=21,
                atr_period=10,
                atr_stop_multiplier=Decimal("2"),
                atr_take_multiplier=Decimal("4"),
                order_size=Decimal("1"),
                trade_mode="cross",
                signal_mode="long_only",
                position_mode="net",
                environment="demo",
                tp_sl_trigger_type="mark",
            ),
        )

        avg_price, snapshot_at = QuantApp._strategy_live_chart_position_avg_price(app, session)

        self.assertEqual(avg_price, Decimal("120"))
        self.assertEqual(snapshot_at, refreshed_at)

    def test_create_session_engine_seeds_api_name_for_notification_fallback(self) -> None:
        app = QuantApp.__new__(QuantApp)
        app.client = MagicMock()
        app._make_session_logger = lambda *args, **kwargs: (lambda message: None)
        app.market_data_hub = None

        engine = QuantApp._create_session_engine(
            app,
            strategy_id="ema_dynamic_order",
            strategy_name="EMA 动态委托",
            session_id="S35",
            symbol="DOGE-USDT-SWAP",
            api_name="QQzhangyong",
            log_file_path=None,
            notifier=None,
            direction_label="只做空",
            run_mode_label="交易并下单",
        )

        self.assertEqual(engine._api_name, "QQzhangyong")

    def test_strategy_live_chart_event_time_markers_include_close_add_and_reduce(self) -> None:
        app = QuantApp.__new__(QuantApp)
        app._strategy_trade_ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="L01",
                history_record_id="H01",
                session_id="S01",
                api_name="moni",
                strategy_id="ema_dynamic_order",
                strategy_name="EMA dynamic",
                symbol="SOL-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                environment="demo",
                closed_at=datetime(2026, 4, 28, 10, 15),
                opened_at=datetime(2026, 4, 28, 9, 0),
                entry_order_id="ent001",
                exit_order_id="exi003",
            )
        ]
        app._credentials_for_profile_or_none = lambda profile_name: SimpleNamespace(profile_name=profile_name)
        app.client = SimpleNamespace(
            get_fills_history=lambda credentials, **kwargs: [
                SimpleNamespace(
                    fill_time=int(datetime(2026, 4, 28, 9, 0).timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="buy",
                    order_id="ent001",
                    trade_id="t1",
                ),
                SimpleNamespace(
                    fill_time=int(datetime(2026, 4, 28, 9, 30).timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="buy",
                    order_id="ent002",
                    trade_id="t2",
                ),
                SimpleNamespace(
                    fill_time=int(datetime(2026, 4, 28, 9, 45).timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="sell",
                    order_id="red001",
                    trade_id="t3",
                ),
                SimpleNamespace(
                    fill_time=int(datetime(2026, 4, 28, 10, 15).timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="sell",
                    order_id="exi003",
                    trade_id="t4",
                ),
            ]
        )
        session = SimpleNamespace(
            session_id="S01",
            history_record_id="H01",
            api_name="moni",
            active_trade=SimpleNamespace(opened_logged_at=datetime(2026, 4, 28, 9, 0), entry_order_id="ent001"),
            config=SimpleNamespace(environment="demo"),
        )

        markers = QuantApp._strategy_live_chart_event_time_markers(app, session, "SOL-USDT-SWAP")

        self.assertEqual([marker.key for marker in markers], ["open:L01", "close:L01", "add:ent002", "reduce:red001"])

    def test_strategy_live_chart_event_time_markers_anchor_by_trade_direction(self) -> None:
        opened_at = datetime(2026, 4, 28, 9, 0)
        closed_at = datetime(2026, 4, 28, 10, 15)
        app = QuantApp.__new__(QuantApp)
        app._strategy_trade_ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="short",
                history_record_id="H01",
                session_id="S01",
                api_name="moni",
                strategy_id="ema55_slope_short",
                strategy_name="EMA55 slope short",
                symbol="SOL-USDT-SWAP",
                direction_label="SHORT_ONLY",
                run_mode_label="TRADE",
                environment="demo",
                opened_at=opened_at,
                closed_at=closed_at,
            ),
            StrategyTradeLedgerRecord(
                record_id="long",
                history_record_id="H02",
                session_id="S02",
                api_name="moni",
                strategy_id="ema_dynamic_order",
                strategy_name="EMA dynamic",
                symbol="ETH-USDT-SWAP",
                direction_label="LONG_ONLY",
                run_mode_label="TRADE",
                environment="demo",
                opened_at=opened_at,
                closed_at=closed_at,
            ),
        ]
        app._credentials_for_profile_or_none = lambda profile_name: None

        short_markers = QuantApp._strategy_live_chart_event_time_markers(
            app,
            SimpleNamespace(session_id="S01", history_record_id="H01", api_name="moni", active_trade=None),
            "SOL-USDT-SWAP",
        )
        long_markers = QuantApp._strategy_live_chart_event_time_markers(
            app,
            SimpleNamespace(session_id="S02", history_record_id="H02", api_name="moni", active_trade=None),
            "ETH-USDT-SWAP",
        )

        self.assertEqual([(marker.key, marker.vertical_anchor) for marker in short_markers], [("open:short", "above"), ("close:short", "below")])
        self.assertEqual([(marker.key, marker.vertical_anchor) for marker in long_markers], [("open:long", "below"), ("close:long", "above")])

    def test_strategy_live_chart_event_time_markers_include_fill_prices(self) -> None:
        opened_at = datetime(2026, 7, 16, 15, 36)
        closed_at = datetime(2026, 7, 17, 7, 20)
        app = QuantApp.__new__(QuantApp)
        app._strategy_trade_ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="L01",
                history_record_id="H01",
                session_id="S01",
                api_name="moni",
                strategy_id="ema55_slope_short",
                strategy_name="EMA55",
                symbol="BTC-USDT-SWAP",
                direction_label="SHORT_ONLY",
                run_mode_label="TRADE",
                environment="demo",
                opened_at=opened_at,
                closed_at=closed_at,
                entry_price=Decimal("64937.00"),
                exit_price=Decimal("63771.00"),
                net_pnl=Decimal("-13.879740197042042"),
            )
        ]
        app._credentials_for_profile_or_none = lambda _profile_name: None

        markers = QuantApp._strategy_live_chart_event_time_markers(
            app,
            SimpleNamespace(session_id="S01", history_record_id="H01", api_name="moni", active_trade=None),
            "BTC-USDT-SWAP",
        )

        self.assertEqual(
            [(marker.key, marker.label) for marker in markers],
            [
                ("open:L01", "开仓 07-16 15:36 | 价格=64937"),
                ("close:L01", "平仓 07-17 07:20 | 价格=63771\n本次盈亏=-13.88 USDT"),
            ],
        )
        self.assertEqual(
            [(marker.event, marker.price, marker.direction, marker.net_pnl) for marker in markers],
            [
                ("open", Decimal("64937.00"), "short", None),
                ("close", Decimal("63771.00"), "short", Decimal("-13.879740197042042")),
            ],
        )

    def test_account_equity_curve_trade_records_match_api_environment_and_visible_range(self) -> None:
        app = QuantApp.__new__(QuantApp)
        app._strategy_trade_ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="visible",
                history_record_id="H1",
                session_id="S1",
                api_name="ReapAi",
                strategy_id="ema",
                strategy_name="EMA",
                symbol="SOL-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                environment="live",
                opened_at=datetime(2026, 8, 30, 1, tzinfo=timezone.utc),
                closed_at=datetime(2026, 8, 30, 3, tzinfo=timezone.utc),
                net_pnl=Decimal("12.34"),
            ),
            StrategyTradeLedgerRecord(
                record_id="other-api",
                history_record_id="H2",
                session_id="S2",
                api_name="xhb",
                strategy_id="ema",
                strategy_name="EMA",
                symbol="BTC-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                environment="live",
                closed_at=datetime(2026, 8, 30, 4, tzinfo=timezone.utc),
            ),
            StrategyTradeLedgerRecord(
                record_id="old",
                history_record_id="H3",
                session_id="S3",
                api_name="ReapAi",
                strategy_id="ema",
                strategy_name="EMA",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="交易并下单",
                environment="live",
                closed_at=datetime(2026, 8, 20, 4, tzinfo=timezone.utc),
            ),
        ]

        records = QuantApp._account_equity_curve_trade_records(
            app,
            ("ReapAi", "live"),
            start_time=datetime(2026, 8, 29, tzinfo=timezone.utc),
            end_time=datetime(2026, 8, 31, tzinfo=timezone.utc),
        )

        self.assertEqual([record.record_id for record in records], ["visible"])

    def test_account_equity_curve_assigns_distinct_stable_colors_to_visible_symbols(self) -> None:
        app = QuantApp.__new__(QuantApp)
        state = SimpleNamespace(symbol_colors={})

        first = QuantApp._account_equity_curve_symbol_colors(
            app,
            state,
            ["SOL-USDT-SWAP", "ETH-USDT-SWAP", "BTC-USDT-SWAP"],
        )
        second = QuantApp._account_equity_curve_symbol_colors(
            app,
            state,
            ["BTC-USDT-SWAP", "SOL-USDT-SWAP"],
        )

        self.assertEqual(len(set(first.values())), 3)
        self.assertEqual(second["BTC-USDT-SWAP"], first["BTC-USDT-SWAP"])
        self.assertEqual(second["SOL-USDT-SWAP"], first["SOL-USDT-SWAP"])

    def test_strategy_live_chart_event_time_markers_ignore_unrelated_fills_after_closed_round(self) -> None:
        opened_at = datetime(2026, 4, 28, 9, 0)
        closed_at = datetime(2026, 4, 28, 10, 15)
        app = QuantApp.__new__(QuantApp)
        app._strategy_trade_ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="L01",
                history_record_id="H01",
                session_id="S01",
                api_name="moni",
                strategy_id="ema_dynamic_order",
                strategy_name="EMA dynamic",
                symbol="SOL-USDT-SWAP",
                direction_label="LONG_ONLY",
                run_mode_label="TRADE",
                environment="demo",
                opened_at=opened_at,
                closed_at=closed_at,
                entry_order_id="ent001",
                exit_order_id="exi001",
            )
        ]
        app._credentials_for_profile_or_none = lambda profile_name: SimpleNamespace(profile_name=profile_name)
        app.client = SimpleNamespace(
            get_fills_history=lambda credentials, **kwargs: [
                SimpleNamespace(
                    fill_time=int(opened_at.timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="buy",
                    order_id="ent001",
                    trade_id="t1",
                ),
                SimpleNamespace(
                    fill_time=int(closed_at.timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="sell",
                    order_id="exi001",
                    trade_id="t2",
                ),
                SimpleNamespace(
                    fill_time=int((closed_at + timedelta(hours=23)).timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="sell",
                    order_id="external001",
                    trade_id="t3",
                ),
            ]
        )
        session = SimpleNamespace(
            session_id="S01",
            history_record_id="H01",
            api_name="moni",
            active_trade=None,
            config=SimpleNamespace(environment="demo"),
        )

        markers = QuantApp._strategy_live_chart_event_time_markers(app, session, "SOL-USDT-SWAP")

        self.assertEqual([marker.key for marker in markers], ["open:L01", "close:L01"])

    def test_strategy_live_chart_event_time_markers_ignore_other_session_fills_same_inst(self) -> None:
        opened_at = datetime(2026, 4, 28, 9, 0)
        closed_at = datetime(2026, 4, 28, 10, 15)
        app = QuantApp.__new__(QuantApp)
        app._strategy_trade_ledger_records = [
            StrategyTradeLedgerRecord(
                record_id="L01",
                history_record_id="H01",
                session_id="S01",
                api_name="moni",
                strategy_id="ema_dynamic_order",
                strategy_name="EMA dynamic",
                symbol="SOL-USDT-SWAP",
                direction_label="LONG_ONLY",
                run_mode_label="TRADE",
                environment="demo",
                opened_at=opened_at,
                closed_at=closed_at,
                entry_order_id="ent001",
                exit_order_id="exi001",
            )
        ]
        app._credentials_for_profile_or_none = lambda profile_name: SimpleNamespace(profile_name=profile_name)
        session = SimpleNamespace(
            session_id="S01",
            history_record_id="H01",
            api_name="moni",
            strategy_id="ema_dynamic_order",
            strategy_name="EMA dynamic",
            active_trade=None,
            config=SimpleNamespace(environment="demo"),
        )
        other_session = SimpleNamespace(
            session_id="S02",
            strategy_id="ema_dynamic_order",
            strategy_name="EMA dynamic",
        )
        own_prefix = _session_order_prefixes(session)[0]
        other_prefix = _session_order_prefixes(other_session)[0]
        app.client = SimpleNamespace(
            get_fills_history=lambda credentials, **kwargs: [
                SimpleNamespace(
                    fill_time=int(opened_at.timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="buy",
                    order_id="ent001",
                    trade_id="t1",
                    raw={"clOrdId": f"{own_prefix}ent042809000000001"},
                ),
                SimpleNamespace(
                    fill_time=int((opened_at + timedelta(minutes=45)).timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="sell",
                    order_id="other001",
                    trade_id="t2",
                    raw={"clOrdId": f"{other_prefix}exi042809450000001"},
                ),
                SimpleNamespace(
                    fill_time=int(closed_at.timestamp() * 1000),
                    inst_id="SOL-USDT-SWAP",
                    side="sell",
                    order_id="exi001",
                    trade_id="t3",
                    raw={"clOrdId": f"{own_prefix}exi042810150000001"},
                ),
            ]
        )

        markers = QuantApp._strategy_live_chart_event_time_markers(app, session, "SOL-USDT-SWAP")

        self.assertEqual([marker.key for marker in markers], ["open:L01", "close:L01"])

    def test_session_can_be_cleared_only_when_stopped_and_not_running(self) -> None:
        stopped = SimpleNamespace(status="\u5df2\u505c\u6b62", engine=SimpleNamespace(is_running=False))
        stopping = SimpleNamespace(status="\u505c\u6b62\u4e2d", engine=SimpleNamespace(is_running=False))
        running = SimpleNamespace(status="\u8fd0\u884c\u4e2d", engine=SimpleNamespace(is_running=True))

        self.assertTrue(QuantApp._session_can_be_cleared(stopped))
        self.assertFalse(QuantApp._session_can_be_cleared(stopping))
        self.assertFalse(QuantApp._session_can_be_cleared(running))

    def test_next_session_selection_after_clear_prefers_existing_selected_session(self) -> None:
        self.assertEqual(
            QuantApp._next_session_selection_after_clear("S02", ("S01", "S02", "S03")),
            "S02",
        )

    def test_next_session_selection_after_clear_falls_back_to_first_remaining(self) -> None:
        self.assertEqual(
            QuantApp._next_session_selection_after_clear("S02", ("S03", "S04")),
            "S03",
        )

    def test_next_session_selection_after_clear_returns_none_when_empty(self) -> None:
        self.assertIsNone(QuantApp._next_session_selection_after_clear("S02", ()))

    def test_session_blocks_history_deletion_when_running_or_stopping(self) -> None:
        running = SimpleNamespace(status="\u8fd0\u884c\u4e2d", engine=SimpleNamespace(is_running=True))
        stopping = SimpleNamespace(status="\u505c\u6b62\u4e2d", engine=SimpleNamespace(is_running=False))
        stopped = SimpleNamespace(status="\u5df2\u505c\u6b62", engine=SimpleNamespace(is_running=False))

        self.assertTrue(QuantApp._session_blocks_history_deletion(running))
        self.assertTrue(QuantApp._session_blocks_history_deletion(stopping))
        self.assertFalse(QuantApp._session_blocks_history_deletion(stopped))

    def test_next_history_selection_after_mutation_prefers_existing_selected_record(self) -> None:
        self.assertEqual(
            QuantApp._next_history_selection_after_mutation("R02", ("R01", "R02", "R03")),
            "R02",
        )

    def test_next_history_selection_after_mutation_falls_back_to_first_remaining(self) -> None:
        self.assertEqual(
            QuantApp._next_history_selection_after_mutation("R02", ("R03", "R04")),
            "R03",
        )

    def test_next_history_selection_after_mutation_returns_none_when_empty(self) -> None:
        self.assertIsNone(QuantApp._next_history_selection_after_mutation("R02", ()))


class StrategyTemplateImportExportTest(TestCase):
    def test_strategy_template_payload_round_trip_preserves_config(self) -> None:
        config = StrategyConfig(
            inst_id="SOL-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("58.82"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            trend_ema_period=55,
            big_ema_period=233,
            strategy_id=STRATEGY_DYNAMIC_SHORT_ID,
            poll_seconds=10.0,
            risk_amount=Decimal("10"),
            trade_inst_id="SOL-USDT-SWAP",
            tp_sl_mode="exchange",
            local_tp_sl_inst_id=None,
            entry_side_mode="follow_signal",
            run_mode="trade",
            take_profit_mode="dynamic",
            max_entries_per_trend=1,
            entry_reference_ema_period=55,
            dynamic_two_r_break_even=True,
            dynamic_fee_offset_enabled=True,
            startup_chase_current_signal=True,
            startup_chase_window_seconds=300,
            time_stop_break_even_enabled=False,
            time_stop_break_even_bars=0,
            trader_virtual_stop_loss=True,
        )
        session = SimpleNamespace(
            api_name="moni",
            strategy_id=STRATEGY_DYNAMIC_SHORT_ID,
            strategy_name="EMA 动态委托做空",
            direction_label="只做空",
            run_mode_label="交易并下单",
            symbol="SOL-USDT-SWAP",
            config=config,
        )

        payload = _build_strategy_template_payload(session)
        record = _strategy_template_record_from_payload(payload)

        self.assertIsNotNone(record)
        assert record is not None
        self.assertFalse(payload["includes_credentials"])
        self.assertEqual(record.api_name, "moni")
        self.assertEqual(record.strategy_id, STRATEGY_DYNAMIC_SHORT_ID)
        self.assertEqual(record.strategy_name, "EMA 动态委托做空")
        self.assertEqual(record.direction_label, "只做空")
        self.assertEqual(record.symbol, "SOL-USDT-SWAP")
        self.assertTrue(record.config.startup_chase_current_signal)
        self.assertEqual(record.config.startup_chase_window_seconds, 300)
        self.assertEqual(record.config.trade_inst_id, "SOL-USDT-SWAP")
        self.assertEqual(record.config.take_profit_mode, "dynamic")
        self.assertTrue(record.config.trader_virtual_stop_loss)

    def test_resolve_import_api_profile_prefers_matching_profile(self) -> None:
        self.assertEqual(
            _resolve_import_api_profile("moni", "local", {"local", "moni"}),
            ("moni", "已自动切换到导出文件里的 API：moni"),
        )

    def test_apply_strategy_template_record_keeps_current_api_when_source_profile_missing(self) -> None:
        payload = {
            "strategy_id": STRATEGY_DYNAMIC_SHORT_ID,
            "strategy_name": "EMA 动态委托做空",
            "api_name": "remote",
            "direction_label": "只做空",
            "run_mode_label": "交易并下单",
            "symbol": "SOL-USDT-SWAP",
            "config_snapshot": {
                "inst_id": "SOL-USDT-SWAP",
                "bar": "1H",
                "ema_period": 21,
                "atr_period": 10,
                "atr_stop_multiplier": "2",
                "atr_take_multiplier": "4",
                "order_size": "58.82",
                "trade_mode": "cross",
                "signal_mode": "short_only",
                "position_mode": "net",
                "environment": "demo",
                "tp_sl_trigger_type": "mark",
                "trend_ema_period": 55,
                "big_ema_period": 233,
                "strategy_id": STRATEGY_DYNAMIC_SHORT_ID,
                "poll_seconds": 10,
                "risk_amount": "10",
                "trade_inst_id": "SOL-USDT-SWAP",
                "tp_sl_mode": "exchange",
                "entry_side_mode": "follow_signal",
                "run_mode": "trade",
                "take_profit_mode": "dynamic",
                "max_entries_per_trend": 1,
                "entry_reference_ema_period": 55,
                "dynamic_two_r_break_even": True,
                "dynamic_fee_offset_enabled": True,
                "startup_chase_current_signal": True,
                "startup_chase_window_seconds": 0,
                "time_stop_break_even_enabled": False,
                "time_stop_break_even_bars": 0,
            },
        }
        record = _strategy_template_record_from_payload(payload)
        assert record is not None
        app = SimpleNamespace(
            _strategy_name_to_id={"EMA 动态委托做空": STRATEGY_DYNAMIC_SHORT_ID},
            _credential_profiles={"local": {"api_key": "k", "secret_key": "s", "passphrase": "p", "environment": "live"}},
            _current_credential_profile=lambda: "local",
            _apply_credentials_profile=MagicMock(),
            _on_strategy_selected=MagicMock(),
            _sync_dynamic_take_profit_controls=MagicMock(),
            _ensure_importable_strategy_symbols=MagicMock(),
            _apply_strategy_parameter_fixed_values=MagicMock(),
            strategy_name=_Var(),
            symbol=_Var(),
            trade_symbol=_Var(),
            local_tp_sl_symbol=_Var(),
            bar=_Var(),
            ema_type=_Var(),
            ema_period=_Var(),
            trend_ema_type=_Var(),
            trend_ema_period=_Var(),
            big_ema_period=_Var(),
            entry_reference_ema_type=_Var(),
            entry_reference_ema_period=_Var(),
            atr_period=_Var(),
            stop_atr=_Var(),
            take_atr=_Var(),
            risk_amount=_Var(),
            order_size=_Var(),
            poll_seconds=_Var(),
            signal_mode_label=_Var(),
            take_profit_mode_label=_Var(),
            max_entries_per_trend=_Var(),
            trend_ema_slope_filter_enabled=_Var(False),
            trend_ema_slope_filter_min_ratio=_Var(),
            atr_percentile_filter_max=_Var(),
            body_retest_breakdown_atr_multiplier=_Var(),
            body_retest_retest_atr_multiplier=_Var(),
            body_retest_stop_buffer_atr_multiplier=_Var(),
            body_retest_body_atr_limit=_Var(),
            body_retest_watch_bars=_Var(),
            startup_chase_current_signal=_Var(False),
            startup_chase_window_seconds=_Var(),
            daily_filter_enabled=_Var(False),
            daily_filter_boundary_label=_Var(),
            daily_filter_mode_label=_Var(),
            daily_filter_scope_label=_Var(),
            daily_filter_ma_type=_Var(),
            daily_filter_period=_Var(),
            ema55_slope_exit_enabled=_Var(False),
            ema55_slope_lock_profit_enabled=_Var(False),
            dynamic_two_r_break_even=_Var(False),
            dynamic_break_even_trigger_r=_Var(),
            ema55_slope_lock_profit_trigger_r=_Var(),
            ema55_slope_negative_entry_bars=_Var(),
            dynamic_first_lock_r=_Var(),
            dynamic_trailing_step_r=_Var(),
            dynamic_protection_rules_json=_Var(),
            dynamic_fee_offset_enabled=_Var(False),
            time_stop_break_even_enabled=_Var(False),
            time_stop_break_even_bars=_Var(),
            trend_ema_close_exit_after_trigger_r_enabled=_Var(False),
            trend_ema_close_exit_after_trigger_r=_Var(),
            run_mode_label=_Var(),
            trade_mode_label=_Var(),
            position_mode_label=_Var(),
            trigger_type_label=_Var(),
            tp_sl_mode_label=_Var(),
            entry_side_mode_label=_Var(),
            environment_label=_Var("实盘 live"),
        )
        app._resolve_strategy_template_definition = lambda item: QuantApp._resolve_strategy_template_definition(app, item)
        app._format_optional_positive_entry_decimal = lambda value: QuantApp._format_optional_positive_entry_decimal(value)
        app._credential_profile_environment_value = (
            lambda profile_name, fallback="": QuantApp._credential_profile_environment_value(
                app,
                profile_name,
                fallback=fallback,
            )
        )
        app._environment_label_for_profile = lambda profile_name: QuantApp._environment_label_for_profile(app, profile_name)

        definition, resolved_api_name, api_note = QuantApp._apply_strategy_template_record(app, record)

        self.assertEqual(definition.name, "EMA 动态委托做空")
        self.assertEqual(resolved_api_name, "local")
        self.assertIn("保留当前 API：local", api_note)
        self.assertEqual(app.strategy_name.get(), "EMA 动态委托做空")
        self.assertEqual(app.symbol.get(), "SOL-USDT-SWAP")
        self.assertEqual(app.risk_amount.get(), "10")
        self.assertTrue(app.startup_chase_current_signal.get())
        self.assertEqual(app.tp_sl_mode_label.get(), "OKX 托管（仅同标的永续）")
        self.assertEqual(app.environment_label.get(), "实盘 live")
        app._apply_credentials_profile.assert_not_called()
        app._ensure_importable_strategy_symbols.assert_called_once_with("SOL-USDT-SWAP", "")

    def test_strategy_template_record_preserves_zero_entry_reference_and_unlimited_entries(self) -> None:
        payload = {
            "strategy_id": STRATEGY_DYNAMIC_LONG_ID,
            "strategy_name": "EMA 动态委托做多",
            "api_name": "moni",
            "direction_label": "只做多",
            "run_mode_label": "交易并下单",
            "symbol": "DOGE-USDT-SWAP",
            "config_snapshot": {
                "inst_id": "DOGE-USDT-SWAP",
                "bar": "1H",
                "ema_type": "ema",
                "ema_period": 5,
                "atr_period": 10,
                "atr_stop_multiplier": "1",
                "atr_take_multiplier": "1",
                "order_size": "0",
                "trade_mode": "cross",
                "signal_mode": "long_only",
                "position_mode": "net",
                "environment": "demo",
                "tp_sl_trigger_type": "mark",
                "trend_ema_type": "ema",
                "trend_ema_period": 13,
                "big_ema_period": 233,
                "strategy_id": STRATEGY_DYNAMIC_LONG_ID,
                "poll_seconds": 10,
                "risk_amount": "10",
                "trade_inst_id": "DOGE-USDT-SWAP",
                "tp_sl_mode": "exchange",
                "entry_side_mode": "follow_signal",
                "run_mode": "trade",
                "take_profit_mode": "dynamic",
                "max_entries_per_trend": 0,
                "entry_reference_ema_period": 0,
                "dynamic_two_r_break_even": True,
                "dynamic_break_even_trigger_r": 3,
                "dynamic_fee_offset_enabled": True,
                "dynamic_protection_rules": [
                    {"trigger_r": 3, "action": "break_even"},
                    {"trigger_r": 6, "action": "lock_profit", "lock_r": 1, "trail_mode": "step", "trail_every_r": 1, "trail_add_r": 1},
                    {"trigger_r": 11, "action": "lock_profit", "lock_r": 10, "trail_mode": "step", "trail_every_r": 1, "trail_add_r": 1},
                ],
                "startup_chase_current_signal": False,
                "startup_chase_window_seconds": 0,
                "time_stop_break_even_enabled": False,
                "time_stop_break_even_bars": 0,
            },
        }

        record = _strategy_template_record_from_payload(payload)

        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(record.config.entry_reference_ema_period, 0)
        self.assertEqual(record.config.max_entries_per_trend, 0)


    def test_confirm_bundle_import_api_access_skips_prompt_for_unlocked_current_protected_api(self) -> None:
        item = SimpleNamespace(
            record=SimpleNamespace(
                api_name="desk",
                strategy_name="Demo",
                strategy_id=STRATEGY_DYNAMIC_SHORT_ID,
            )
        )
        bundle = SimpleNamespace(items=(item,))
        app = SimpleNamespace(
            _credential_profiles={"desk": {"api_key": "k", "secret_key": "s", "passphrase": "p"}},
            _current_credential_profile=lambda: "desk",
            _ensure_credential_profile_access=MagicMock(return_value=True),
        )
        app._resolve_bundle_import_api = lambda record, *, mode, selected_api_name: QuantApp._resolve_bundle_import_api(
            app,
            record,
            mode=mode,
            selected_api_name=selected_api_name,
        )

        allowed = QuantApp._confirm_bundle_import_api_access(
            app,
            bundle,
            selection={"mode": "current", "auto_start": "0"},
            selected_items=(item,),
            per_item_api_map={},
        )

        self.assertTrue(allowed)
        app._ensure_credential_profile_access.assert_called_once_with("desk", prompt=True)

    def test_apply_strategy_template_record_blocks_protected_api_until_password_confirmed(self) -> None:
        payload = {
            "strategy_id": STRATEGY_DYNAMIC_SHORT_ID,
            "strategy_name": "EMA 动态委托做空",
            "api_name": "desk",
            "direction_label": "只做空",
            "run_mode_label": "交易并下单",
            "symbol": "SOL-USDT-SWAP",
            "config_snapshot": {
                "inst_id": "SOL-USDT-SWAP",
                "bar": "1H",
                "ema_period": 21,
                "atr_period": 10,
                "atr_stop_multiplier": "2",
                "atr_take_multiplier": "4",
                "order_size": "58.82",
                "trade_mode": "cross",
                "signal_mode": "short_only",
                "position_mode": "net",
                "environment": "demo",
                "tp_sl_trigger_type": "mark",
                "trend_ema_period": 55,
                "big_ema_period": 233,
                "strategy_id": STRATEGY_DYNAMIC_SHORT_ID,
                "poll_seconds": 10,
                "risk_amount": "10",
                "trade_inst_id": "SOL-USDT-SWAP",
                "tp_sl_mode": "exchange",
                "entry_side_mode": "follow_signal",
                "run_mode": "trade",
                "take_profit_mode": "dynamic",
                "max_entries_per_trend": 1,
                "entry_reference_ema_period": 55,
                "dynamic_two_r_break_even": True,
                "dynamic_fee_offset_enabled": True,
                "startup_chase_current_signal": True,
                "startup_chase_window_seconds": 0,
                "time_stop_break_even_enabled": False,
                "time_stop_break_even_bars": 0,
            },
        }
        record = _strategy_template_record_from_payload(payload)
        assert record is not None
        app = SimpleNamespace(
            _strategy_name_to_id={"EMA 动态委托做空": STRATEGY_DYNAMIC_SHORT_ID},
            _credential_profiles={
                "desk": {"api_key": "k", "secret_key": "s", "passphrase": "p", "environment": "demo"},
                "moni": {"api_key": "k2", "secret_key": "s2", "passphrase": "p2", "environment": "demo"},
            },
            _current_credential_profile=lambda: "moni",
            _ensure_credential_profile_access=MagicMock(return_value=False),
            _apply_credentials_profile=MagicMock(),
        )
        app._resolve_strategy_template_definition = lambda item: QuantApp._resolve_strategy_template_definition(app, item)

        with self.assertRaisesRegex(ValueError, "未完成密码验证"):
            QuantApp._apply_strategy_template_record(app, record)

        app._ensure_credential_profile_access.assert_called_once_with("desk", prompt=True)
        app._apply_credentials_profile.assert_not_called()

    def test_import_strategy_template_bundle_stops_when_protected_api_password_not_confirmed(self) -> None:
        item = SimpleNamespace(
            record=SimpleNamespace(
                api_name="desk",
                strategy_name="Demo",
                strategy_id=STRATEGY_DYNAMIC_SHORT_ID,
                config=SimpleNamespace(startup_chase_current_signal=False),
                symbol="SOL-USDT-SWAP",
            )
        )
        bundle = SimpleNamespace(
            package_name="测试组合包",
            items=(item,),
            auto_start_on_import=False,
        )
        dialog = SimpleNamespace(
            result_payload={
                "mode": "selected",
                "api_name": "desk",
                "auto_start": "0",
                "selected_indices": "0",
            }
        )
        app = SimpleNamespace(
            root=object(),
            _credential_profiles={
                "desk": {"api_key": "k", "secret_key": "s", "passphrase": "p"},
                "moni": {"api_key": "k2", "secret_key": "s2", "passphrase": "p2"},
            },
            _current_credential_profile=lambda: "moni",
            _confirm_bundle_import_api_access=MagicMock(return_value=False),
            _apply_strategy_template_record=MagicMock(),
        )

        with TemporaryDirectory() as temp_dir:
            bundle_path = Path(temp_dir) / "bundle.json"
            bundle_path.write_text("{}", encoding="utf-8")
            import_globals = QuantApp.import_strategy_template_bundle.__globals__
            patched_globals = {
                "filedialog": SimpleNamespace(askopenfilename=lambda **_: str(bundle_path)),
                "_strategy_template_bundle_from_payload": lambda payload, **_: bundle,
                "StrategyBundleImportDialog": lambda *args, **kwargs: dialog,
            }
            with patch.dict(import_globals, patched_globals):
                QuantApp.import_strategy_template_bundle(app)

        app._confirm_bundle_import_api_access.assert_called_once()
        app._apply_strategy_template_record.assert_not_called()

    def test_import_strategy_template_bundle_overrides_first_item_risk_amount_before_apply(self) -> None:
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            trend_ema_period=55,
            big_ema_period=233,
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10.0,
            risk_amount=Decimal("100"),
            trade_inst_id="ETH-USDT-SWAP",
            tp_sl_mode="local_trade",
            entry_side_mode="follow_signal",
            run_mode="trade",
            take_profit_mode="dynamic",
            max_entries_per_trend=1,
            entry_reference_ema_period=55,
            dynamic_two_r_break_even=True,
            dynamic_fee_offset_enabled=True,
            startup_chase_current_signal=False,
            startup_chase_window_seconds=0,
            time_stop_break_even_enabled=False,
            time_stop_break_even_bars=0,
        )
        payload = {
            "strategy_id": STRATEGY_DYNAMIC_LONG_ID,
            "strategy_name": "Demo Long",
            "api_name": "moni",
            "direction_label": "只做多",
            "run_mode_label": "交易并下单",
            "symbol": "ETH-USDT-SWAP",
            "config_snapshot": {
                "inst_id": "ETH-USDT-SWAP",
                "bar": "1H",
                "ema_period": 21,
                "atr_period": 10,
                "atr_stop_multiplier": "2",
                "atr_take_multiplier": "4",
                "order_size": "1",
                "trade_mode": "cross",
                "signal_mode": "long_only",
                "position_mode": "net",
                "environment": "demo",
                "tp_sl_trigger_type": "mark",
                "trend_ema_period": 55,
                "big_ema_period": 233,
                "strategy_id": STRATEGY_DYNAMIC_LONG_ID,
                "poll_seconds": 10,
                "risk_amount": "100",
                "trade_inst_id": "ETH-USDT-SWAP",
                "tp_sl_mode": "local_trade",
                "entry_side_mode": "follow_signal",
                "run_mode": "trade",
                "take_profit_mode": "dynamic",
                "max_entries_per_trend": 1,
                "entry_reference_ema_period": 55,
                "dynamic_two_r_break_even": True,
                "dynamic_fee_offset_enabled": True,
                "startup_chase_current_signal": False,
                "startup_chase_window_seconds": 0,
                "time_stop_break_even_enabled": False,
                "time_stop_break_even_bars": 0,
            },
        }
        record = _strategy_template_record_from_payload(payload)
        assert record is not None
        item = SimpleNamespace(record=record, unit_quota=Decimal("0.1"))
        bundle = SimpleNamespace(package_name="测试组合包", items=(item,), auto_start_on_import=False)
        dialog = SimpleNamespace(
            result_payload={
                "mode": "selected",
                "api_name": "moni",
                "auto_start": "0",
                "selected_indices": "0",
                "per_item_risk_map": "0=250",
            }
        )
        app = SimpleNamespace(
            root=object(),
            _credential_profiles={"moni": {"api_key": "k", "secret_key": "s", "passphrase": "p", "environment": "demo"}},
            _current_credential_profile=lambda: "moni",
            _confirm_bundle_import_api_access=MagicMock(return_value=True),
            _resolve_bundle_import_api=MagicMock(return_value=("moni", "")),
            _apply_strategy_template_record=MagicMock(return_value=(SimpleNamespace(name="Demo Long"), "moni", "")),
        )
        app._credential_profile_environment_value = (
            lambda profile_name, fallback="": QuantApp._credential_profile_environment_value(
                app,
                profile_name,
                fallback=fallback,
            )
        )
        app._config_with_api_environment = (
            lambda config, api_name: QuantApp._config_with_api_environment(app, config, api_name)
        )

        with TemporaryDirectory() as temp_dir:
            bundle_path = Path(temp_dir) / "bundle.json"
            bundle_path.write_text("{}", encoding="utf-8")
            import_globals = QuantApp.import_strategy_template_bundle.__globals__
            patched_globals = {
                "filedialog": SimpleNamespace(askopenfilename=lambda **_: str(bundle_path)),
                "_strategy_template_bundle_from_payload": lambda payload, **_: bundle,
                "StrategyBundleImportDialog": lambda *args, **kwargs: dialog,
                "_show_strategy_bundle_import_result_dialog": lambda *args, **kwargs: None,
            }
            with patch.dict(import_globals, patched_globals):
                QuantApp.import_strategy_template_bundle(app)

        applied_record = app._apply_strategy_template_record.call_args.args[0]
        self.assertEqual(applied_record.config.risk_amount, Decimal("250"))
        self.assertEqual(applied_record.config.order_size, Decimal("0"))

    def test_import_strategy_template_bundle_overrides_auto_started_item_risk_amount(self) -> None:
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            trend_ema_period=55,
            big_ema_period=233,
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            poll_seconds=10.0,
            risk_amount=Decimal("100"),
            trade_inst_id="ETH-USDT-SWAP",
            tp_sl_mode="local_trade",
            entry_side_mode="follow_signal",
            run_mode="trade",
            take_profit_mode="dynamic",
            max_entries_per_trend=1,
            entry_reference_ema_period=55,
            dynamic_two_r_break_even=True,
            dynamic_fee_offset_enabled=True,
            startup_chase_current_signal=False,
            startup_chase_window_seconds=0,
            time_stop_break_even_enabled=False,
            time_stop_break_even_bars=0,
        )
        payload = {
            "strategy_id": STRATEGY_DYNAMIC_LONG_ID,
            "strategy_name": "Demo Long",
            "api_name": "moni",
            "direction_label": "只做多",
            "run_mode_label": "交易并下单",
            "symbol": "ETH-USDT-SWAP",
            "config_snapshot": {
                "inst_id": "ETH-USDT-SWAP",
                "bar": "1H",
                "ema_period": 21,
                "atr_period": 10,
                "atr_stop_multiplier": "2",
                "atr_take_multiplier": "4",
                "order_size": "1",
                "trade_mode": "cross",
                "signal_mode": "long_only",
                "position_mode": "net",
                "environment": "demo",
                "tp_sl_trigger_type": "mark",
                "trend_ema_period": 55,
                "big_ema_period": 233,
                "strategy_id": STRATEGY_DYNAMIC_LONG_ID,
                "poll_seconds": 10,
                "risk_amount": "100",
                "trade_inst_id": "ETH-USDT-SWAP",
                "tp_sl_mode": "local_trade",
                "entry_side_mode": "follow_signal",
                "run_mode": "trade",
                "take_profit_mode": "dynamic",
                "max_entries_per_trend": 1,
                "entry_reference_ema_period": 55,
                "dynamic_two_r_break_even": True,
                "dynamic_fee_offset_enabled": True,
                "startup_chase_current_signal": False,
                "startup_chase_window_seconds": 0,
                "time_stop_break_even_enabled": False,
                "time_stop_break_even_bars": 0,
            },
        }
        record = _strategy_template_record_from_payload(payload)
        assert record is not None
        item = SimpleNamespace(record=record, unit_quota=Decimal("0.1"))
        bundle = SimpleNamespace(package_name="测试组合包", items=(item,), auto_start_on_import=True)
        dialog = SimpleNamespace(
            result_payload={
                "mode": "selected",
                "api_name": "moni",
                "auto_start": "1",
                "selected_indices": "0",
                "per_item_risk_map": "0=320",
            }
        )
        app = SimpleNamespace(
            root=object(),
            _credential_profiles={"moni": {"api_key": "k", "secret_key": "s", "passphrase": "p", "environment": "live"}},
            _current_credential_profile=lambda: "moni",
            _confirm_bundle_import_api_access=MagicMock(return_value=True),
            _resolve_bundle_import_api=MagicMock(return_value=("moni", "")),
            _resolve_strategy_template_definition=MagicMock(return_value=SimpleNamespace(name="Demo Long", default_signal_label="只做多")),
            _credentials_for_profile_or_none=MagicMock(return_value=object()),
            _build_notifier=MagicMock(return_value=object()),
            _start_strategy_session=MagicMock(return_value="S01"),
            _focus_first_running_session=MagicMock(return_value=False),
        )
        app._credential_profile_environment_value = (
            lambda profile_name, fallback="": QuantApp._credential_profile_environment_value(
                app,
                profile_name,
                fallback=fallback,
            )
        )
        app._config_with_api_environment = (
            lambda config, api_name: QuantApp._config_with_api_environment(app, config, api_name)
        )

        with TemporaryDirectory() as temp_dir:
            bundle_path = Path(temp_dir) / "bundle.json"
            bundle_path.write_text("{}", encoding="utf-8")
            import_globals = QuantApp.import_strategy_template_bundle.__globals__
            patched_globals = {
                "filedialog": SimpleNamespace(askopenfilename=lambda **_: str(bundle_path)),
                "_strategy_template_bundle_from_payload": lambda payload, **_: bundle,
                "StrategyBundleImportDialog": lambda *args, **kwargs: dialog,
                "_show_strategy_bundle_import_result_dialog": lambda *args, **kwargs: None,
            }
            with patch.dict(import_globals, patched_globals):
                QuantApp.import_strategy_template_bundle(app)

        started_config = app._start_strategy_session.call_args.kwargs["config"]
        self.assertEqual(started_config.risk_amount, Decimal("320"))
        self.assertEqual(started_config.order_size, Decimal("0"))
        self.assertEqual(started_config.environment, "live")


class StrategyDuplicateLaunchGuardTest(TestCase):
    @staticmethod
    def _make_config(*, risk_amount: str = "10") -> StrategyConfig:
        return StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            trend_ema_period=55,
            big_ema_period=233,
            strategy_id="ema_dynamic_order_long",
            poll_seconds=10.0,
            risk_amount=Decimal(risk_amount),
            trade_inst_id="ETH-USDT-SWAP",
            tp_sl_mode="exchange",
            local_tp_sl_inst_id=None,
            entry_side_mode="follow_signal",
            run_mode="trade",
            take_profit_mode="dynamic",
            max_entries_per_trend=1,
            entry_reference_ema_period=55,
            dynamic_two_r_break_even=True,
            dynamic_fee_offset_enabled=True,
            startup_chase_window_seconds=0,
            time_stop_break_even_enabled=False,
            time_stop_break_even_bars=0,
        )

    def test_find_duplicate_strategy_session_blocks_same_api_same_config(self) -> None:
        config = self._make_config()
        active_session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            config=config,
            status="运行中",
            engine=SimpleNamespace(is_running=True),
        )
        app = SimpleNamespace(sessions={"S01": active_session})
        app._session_blocks_duplicate_launch = lambda session: QuantApp._session_blocks_duplicate_launch(session)

        duplicate = QuantApp._find_duplicate_strategy_session(app, api_name="moni", config=config)

        self.assertIs(duplicate, active_session)

    def test_find_duplicate_strategy_session_ignores_stopped_and_other_api(self) -> None:
        config = self._make_config()
        stopped_session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            config=config,
            status="已停止",
            engine=SimpleNamespace(is_running=False),
        )
        other_api_session = SimpleNamespace(
            session_id="S02",
            api_name="other",
            config=config,
            status="运行中",
            engine=SimpleNamespace(is_running=True),
        )
        app = SimpleNamespace(sessions={"S01": stopped_session, "S02": other_api_session})
        app._session_blocks_duplicate_launch = lambda session: QuantApp._session_blocks_duplicate_launch(session)

        duplicate = QuantApp._find_duplicate_strategy_session(app, api_name="moni", config=config)

        self.assertIsNone(duplicate)

    def test_find_duplicate_strategy_session_ignores_recoverable_session(self) -> None:
        config = self._make_config()
        recoverable_session = SimpleNamespace(
            session_id="S03",
            api_name="moni",
            config=config,
            status="待恢复",
            engine=SimpleNamespace(is_running=False),
        )
        app = SimpleNamespace(sessions={"S03": recoverable_session})
        app._session_blocks_duplicate_launch = lambda session: QuantApp._session_blocks_duplicate_launch(session)

        duplicate = QuantApp._find_duplicate_strategy_session(app, api_name="moni", config=config)

        self.assertIsNone(duplicate)

    def test_upsert_session_row_marks_duplicate_conflict_tag(self) -> None:
        config = self._make_config()
        session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            trader_id="",
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            net_pnl_total=Decimal("0"),
            last_net_pnl=Decimal("1.25"),
            display_status="等待信号",
            started_at=datetime(2026, 4, 23, 22, 6, 41),
            status="运行中",
            engine=SimpleNamespace(is_running=True),
            config=config,
            email_notifications_enabled=True,
        )
        peer = SimpleNamespace(
            session_id="S02",
            api_name="moni",
            status="运行中",
            engine=SimpleNamespace(is_running=True),
            config=config,
        )
        app = SimpleNamespace(
            session_tree=_SessionTreeStub(),
            _session_live_pnl_snapshot=lambda _session: (None, None),
            _session_open_position_amount_text=lambda _session: "-",
            _session_recovery_reason_summary=lambda _session: "",
            _session_runtime_entry_price_text=lambda _session: "-",
            _session_runtime_stop_price_text=lambda _session: "-",
            _session_runtime_take_profit_text=lambda _session: "-",
            _format_session_started_at=lambda value: QuantApp._format_session_started_at(value),
            sessions={"S01": session, "S02": peer},
            notify_enabled=_Var(True),
        )
        app._trader_desk_draft_by_id = lambda _trader_id: None

        QuantApp._upsert_session_row(app, session)

        self.assertEqual(app.session_tree.rows["S01"]["tags"], ("duplicate_conflict",))
        self.assertEqual(app.session_tree.rows["S01"]["values"][0], "S01")
        self.assertEqual(app.session_tree.rows["S01"]["values"][1], "-")
        self.assertEqual(app.session_tree.rows["S01"]["values"][2], "开")
        self.assertEqual(app.session_tree.rows["S01"]["values"][4], "-")
        self.assertEqual(app.session_tree.rows["S01"]["values"][5], "普通量化")
        self.assertEqual(app.session_tree.rows["S01"]["values"][7], "交易并下单")
        self.assertEqual(app.session_tree.rows["S01"]["values"][10], "1H")
        self.assertEqual(app.session_tree.rows["S01"]["values"][12], "10")
        self.assertEqual(app.session_tree.rows["S01"]["values"][18], "-")
        self.assertEqual(app.session_tree.rows["S01"]["values"][19], "-")
        self.assertEqual(app.session_tree.rows["S01"]["values"][21], "+1.25")
    def test_session_trader_label_prefers_trader_id_and_falls_back_to_dash(self) -> None:
        trader_session = SimpleNamespace(trader_id="T001")
        plain_session = SimpleNamespace(trader_id="")
        app = SimpleNamespace(
            _trader_desk_draft_by_id=lambda trader_id: SimpleNamespace(trader_id=trader_id) if trader_id == "T001" else None
        )

        self.assertEqual(QuantApp._session_trader_label(app, trader_session), "T001")
        self.assertEqual(QuantApp._session_trader_label(app, plain_session), "-")

    def test_session_email_status_label_reflects_global_and_session_switches(self) -> None:
        session = SimpleNamespace(email_notifications_enabled=True)
        app = SimpleNamespace(notify_enabled=_Var(True))

        self.assertEqual(QuantApp._session_email_status_label(app, session), "开")

        session.email_notifications_enabled = False
        self.assertEqual(QuantApp._session_email_status_label(app, session), "关")

        app.notify_enabled.set(False)
        self.assertEqual(QuantApp._session_email_status_label(app, session), "总关")

    def test_toggle_global_email_notifications_updates_runtime_state(self) -> None:
        logs: list[str] = []
        app = SimpleNamespace(
            notify_enabled=_Var(True),
            global_email_toggle_text=_Var("发邮件：开"),
            _refresh_global_email_toggle_text=lambda: QuantApp._refresh_global_email_toggle_text(app),
            _refresh_running_session_tree=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
            _save_notification_settings_now=MagicMock(),
            _enqueue_log=logs.append,
        )

        QuantApp.toggle_global_email_notifications(app)

        self.assertFalse(app.notify_enabled.get())
        self.assertEqual(app.global_email_toggle_text.get(), "发邮件：关")
        app._refresh_running_session_tree.assert_called_once()
        app._refresh_selected_session_details.assert_called_once()
        app._save_notification_settings_now.assert_called_once_with(silent=True)
        self.assertEqual(logs[-1], "已关闭全局发邮件。")

    def test_set_selected_session_email_notifications_updates_row_and_detail(self) -> None:
        session = SimpleNamespace(session_id="S01", email_notifications_enabled=True)
        logs: list[str] = []
        app = SimpleNamespace(
            root=object(),
            _selected_session=lambda: session,
            _upsert_session_row=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
            _enqueue_log=logs.append,
        )

        QuantApp._set_selected_session_email_notifications(app, False)

        self.assertFalse(session.email_notifications_enabled)
        app._upsert_session_row.assert_called_once_with(session)
        app._refresh_selected_session_details.assert_called_once()
        self.assertEqual(logs[-1], "已关闭会话 S01 发邮件。")

    def test_session_tree_double_click_toggles_email_only_on_email_column(self) -> None:
        session = SimpleNamespace(session_id="S01", email_notifications_enabled=True)
        tree = _SessionTreeStub()
        tree.rows["S01"] = {"values": (), "tags": (), "text": ""}
        app = SimpleNamespace(
            session_tree=tree,
            sessions={"S01": session},
        )
        toggles: list[bool] = []
        app._set_selected_session_email_notifications = lambda enabled: toggles.append(enabled)

        tree.identify_column = lambda _x: "#3"
        tree.identify_row = lambda _y: "S01"
        result = QuantApp._on_session_tree_double_click(app, SimpleNamespace(x=24, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(toggles, [False])

        toggles.clear()
        tree.identify_column = lambda _x: "#2"
        result = QuantApp._on_session_tree_double_click(app, SimpleNamespace(x=12, y=12))

        self.assertIsNone(result)
        self.assertEqual(toggles, [])

    def test_session_tree_double_click_opens_live_chart_on_symbol_column(self) -> None:
        session = SimpleNamespace(session_id="S01", email_notifications_enabled=True)
        tree = _SessionTreeStub()
        tree.rows["S01"] = {"values": (), "tags": (), "text": ""}
        opened: list[str] = []
        app = SimpleNamespace(
            session_tree=tree,
            sessions={"S01": session},
            open_strategy_live_chart_window=lambda session_id: opened.append(session_id),
        )

        tree.identify_column = lambda _x: "#9"
        tree.identify_row = lambda _y: "S01"
        result = QuantApp._on_session_tree_double_click(app, SimpleNamespace(x=48, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(opened, ["S01"])

    def test_session_tree_double_click_opens_account_equity_curve_on_equity_column(self) -> None:
        session = SimpleNamespace(session_id="S01", email_notifications_enabled=True)
        tree = _SessionTreeStub()
        tree.rows["S01"] = {"values": (), "tags": (), "text": ""}
        opened: list[str] = []
        app = SimpleNamespace(
            session_tree=tree,
            sessions={"S01": session},
            open_account_equity_curve_window_for_session=lambda target_session: opened.append(target_session.session_id),
        )

        tree.identify_column = lambda _x: "#5"
        tree.identify_row = lambda _y: "S01"
        result = QuantApp._on_session_tree_double_click(app, SimpleNamespace(x=40, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(opened, ["S01"])

    def test_session_tree_double_click_opens_trade_detail_on_pnl_columns(self) -> None:
        session = SimpleNamespace(session_id="S01", email_notifications_enabled=True)
        tree = _SessionTreeStub()
        tree.rows["S01"] = {"values": (), "tags": (), "text": ""}
        opened: list[tuple[str, bool]] = []
        app = SimpleNamespace(
            session_tree=tree,
            sessions={"S01": session},
            _open_session_trade_detail_window=lambda target_session, latest_only=False: opened.append(
                (target_session.session_id, latest_only)
            ),
        )

        tree.identify_column = lambda _x: "#15"
        tree.identify_row = lambda _y: "S01"
        result = QuantApp._on_session_tree_double_click(app, SimpleNamespace(x=56, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(opened, [("S01", False)])

        tree.identify_column = lambda _x: "#16"
        result = QuantApp._on_session_tree_double_click(app, SimpleNamespace(x=64, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(opened, [("S01", False), ("S01", True)])

    def test_session_tree_double_click_hint_includes_trade_detail_columns(self) -> None:
        self.assertEqual(QuantApp._session_tree_double_click_hint("#15"), "双击查看这条会话的净盈亏明细")
        self.assertEqual(QuantApp._session_tree_double_click_hint("#16"), "双击查看最近一笔净盈亏明细")

    def test_session_tree_double_click_opens_session_log_on_session_column(self) -> None:
        session = SimpleNamespace(session_id="S01", email_notifications_enabled=True, trader_id="")
        tree = _SessionTreeStub()
        tree.rows["S01"] = {"values": (), "tags": (), "text": ""}
        opened: list[str] = []
        app = SimpleNamespace(
            session_tree=tree,
            sessions={"S01": session},
            open_strategy_session_log=lambda session_id: opened.append(session_id),
        )

        tree.identify_column = lambda _x: "#1"
        tree.identify_row = lambda _y: "S01"
        result = QuantApp._on_session_tree_double_click(app, SimpleNamespace(x=8, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(opened, ["S01"])

    def test_session_tree_double_click_opens_trader_desk_on_trader_column(self) -> None:
        session = SimpleNamespace(session_id="S01", email_notifications_enabled=True, trader_id="T001")
        tree = _SessionTreeStub()
        tree.rows["S01"] = {"values": (), "tags": (), "text": ""}
        opened: list[bool] = []
        app = SimpleNamespace(
            session_tree=tree,
            sessions={"S01": session},
            open_trader_desk_window_for_trader=lambda trader_id: opened.append(trader_id == "T001"),
        )

        tree.identify_column = lambda _x: "#2"
        tree.identify_row = lambda _y: "S01"
        result = QuantApp._on_session_tree_double_click(app, SimpleNamespace(x=16, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(opened, [True])

    def test_open_trader_desk_window_for_trader_focuses_target_row(self) -> None:
        window = SimpleNamespace(
            _refresh_views=MagicMock(),
            _focus_trader_row=MagicMock(),
        )
        app = SimpleNamespace(
            _trader_desk_window=window,
            open_trader_desk_window=MagicMock(),
        )

        QuantApp.open_trader_desk_window_for_trader(app, "T001")

        app.open_trader_desk_window.assert_called_once_with()
        window._refresh_views.assert_called_once_with(select_id="T001")
        window._focus_trader_row.assert_called_once_with("T001")

    def test_session_tree_double_click_hint_maps_supported_columns(self) -> None:
        self.assertEqual(QuantApp._session_tree_double_click_hint("#1"), "双击打开这条会话的独立日志")
        self.assertEqual(QuantApp._session_tree_double_click_hint("#2"), "双击打开并定位对应交易员")
        self.assertEqual(QuantApp._session_tree_double_click_hint("#3"), "双击切换当前会话发邮件开关")
        self.assertEqual(QuantApp._session_tree_double_click_hint("#5"), "双击查看该 API 的账户权益曲线")
        self.assertEqual(QuantApp._session_tree_double_click_hint("#9"), "双击打开这条策略的实时K线图")
        self.assertEqual(QuantApp._session_tree_double_click_hint("#4"), "")

    def test_session_tree_column_key_resolves_inserted_account_equity_column(self) -> None:
        tree = _SessionTreeStub()
        self.assertEqual(QuantApp._session_tree_column_key(tree, "#5"), "account_equity")
        self.assertEqual(QuantApp._session_tree_column_key(tree, "#9"), "symbol")

    def test_session_tree_column_key_prefers_displaycolumns_when_hidden_columns_exist(self) -> None:
        tree = _SessionTreeStub()
        tree.displaycolumns = (
            "session",
            "api",
            "account_equity",
            "strategy",
        )

        self.assertEqual(QuantApp._session_tree_column_key(tree, "#1"), "session")
        self.assertEqual(QuantApp._session_tree_column_key(tree, "#2"), "api")
        self.assertEqual(QuantApp._session_tree_column_key(tree, "#3"), "account_equity")

    def test_session_tree_double_click_opens_account_equity_when_email_column_is_hidden(self) -> None:
        session = SimpleNamespace(session_id="S01", email_notifications_enabled=True)
        tree = _SessionTreeStub()
        tree.displaycolumns = ("session", "api", "account_equity", "strategy")
        tree.rows["S01"] = {"values": (), "tags": (), "text": ""}
        opened: list[str] = []
        app = SimpleNamespace(
            session_tree=tree,
            sessions={"S01": session},
            open_account_equity_curve_window_for_session=lambda target_session: opened.append(target_session.session_id),
        )

        tree.identify_column = lambda _x: "#3"
        tree.identify_row = lambda _y: "S01"
        result = QuantApp._on_session_tree_double_click(app, SimpleNamespace(x=40, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(opened, ["S01"])

    def test_strategy_history_tree_double_click_hint_maps_supported_columns(self) -> None:
        self.assertEqual(QuantApp._strategy_history_tree_double_click_hint("#1"), "双击打开这条历史策略的独立日志")
        self.assertEqual(QuantApp._strategy_history_tree_double_click_hint("#4"), "双击打开对应会话的实时K线图（若仍存在）")
        self.assertEqual(QuantApp._strategy_history_tree_double_click_hint("#2"), "")


    def test_render_strategy_history_view_includes_session_column(self) -> None:
        record = StrategyHistoryRecord(
            record_id="R01",
            session_id="S01",
            api_name="moni",
            strategy_id="ema_dynamic_short",
            strategy_name="EMA 动态委托做空",
            symbol="ETH-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            status="已停止",
            started_at=datetime(2026, 4, 24, 13, 20, 0),
            stopped_at=datetime(2026, 4, 24, 13, 25, 0),
        )
        tree = _SessionTreeStub()
        app = SimpleNamespace(
            _strategy_history_tree=tree,
            _strategy_history_records=[record],
            _strategy_history_selected_record_id=None,
            _strategy_history_sort_column="started",
            _strategy_history_sort_descending=True,
            _next_history_selection_after_mutation=lambda _selected_before, _remaining_ids: None,
            _refresh_strategy_history_filter_controls=lambda: None,
            _refresh_strategy_history_tree_headings=lambda: None,
            _current_strategy_history_filters=lambda: StrategyHistoryFilters(),
            _strategy_history_sort_key=QuantApp._strategy_history_sort_key,
            _refresh_selected_strategy_history_details=lambda: None,
        )

        QuantApp._render_strategy_history_view(app)

        self.assertEqual(tree.rows["R01"]["values"][0], "S01")
        self.assertEqual(tree.rows["R01"]["values"][2], "EMA 动态委托做空")

    def test_strategy_history_filter_options_include_mode_and_pnl(self) -> None:
        records = [
            StrategyHistoryRecord(
                record_id="R01",
                session_id="S01",
                api_name="moni",
                strategy_id="ema_dynamic_short",
                strategy_name="EMA 动态委托做空",
                symbol="ETH-USDT-SWAP",
                direction_label="只做空",
                run_mode_label="交易并下单",
                status="已停止",
                started_at=datetime(2026, 4, 24, 13, 20, 0),
                net_pnl_total=Decimal("12.5"),
            ),
            StrategyHistoryRecord(
                record_id="R02",
                session_id="S02",
                api_name="demo",
                strategy_id="ema_dynamic_long",
                strategy_name="EMA 动态委托做多",
                symbol="BTC-USDT-SWAP",
                direction_label="只做多",
                run_mode_label="只发信号邮件",
                status="异常结束",
                started_at=datetime(2026, 4, 24, 13, 21, 0),
                net_pnl_total=Decimal("-1"),
            ),
        ]

        options = _build_strategy_history_filter_options(records)

        self.assertIn("交易并下单", options["run_mode_label"])
        self.assertIn("只发信号邮件", options["run_mode_label"])
        self.assertEqual(options["pnl_bucket"], ("全部净盈亏", "盈利", "亏损", "持平"))

    def test_render_strategy_history_view_applies_filters_and_sorting(self) -> None:
        earlier = StrategyHistoryRecord(
            record_id="R01",
            session_id="S01",
            api_name="moni",
            strategy_id="ema_dynamic_short",
            strategy_name="EMA 动态委托做空",
            symbol="ETH-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            status="已停止",
            started_at=datetime(2026, 4, 24, 13, 20, 0),
            net_pnl_total=Decimal("1.2"),
        )
        later = StrategyHistoryRecord(
            record_id="R02",
            session_id="S02",
            api_name="moni",
            strategy_id="ema_dynamic_short",
            strategy_name="EMA 动态委托做空",
            symbol="BTC-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            status="已停止",
            started_at=datetime(2026, 4, 24, 13, 25, 0),
            net_pnl_total=Decimal("5.0"),
        )
        filtered_out = StrategyHistoryRecord(
            record_id="R03",
            session_id="S03",
            api_name="demo",
            strategy_id="ema_dynamic_long",
            strategy_name="EMA 动态委托做多",
            symbol="SOL-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="只发信号邮件",
            status="异常结束",
            started_at=datetime(2026, 4, 24, 13, 30, 0),
            net_pnl_total=Decimal("-2"),
        )
        tree = _SessionTreeStub()
        app = SimpleNamespace(
            _strategy_history_tree=tree,
            _strategy_history_records=[earlier, later, filtered_out],
            _strategy_history_selected_record_id=None,
            _strategy_history_sort_column="pnl",
            _strategy_history_sort_descending=True,
            _next_history_selection_after_mutation=lambda _selected_before, remaining_ids: remaining_ids[0] if remaining_ids else None,
            _refresh_strategy_history_filter_controls=lambda: None,
            _refresh_strategy_history_tree_headings=lambda: None,
            _current_strategy_history_filters=lambda: StrategyHistoryFilters(
                api_name="moni",
                run_mode_label="交易并下单",
                pnl_bucket="盈利",
            ),
            _strategy_history_sort_key=QuantApp._strategy_history_sort_key,
            _refresh_selected_strategy_history_details=lambda: None,
        )

        QuantApp._render_strategy_history_view(app)

        self.assertEqual(tuple(tree.rows.keys()), ("R02", "R01"))
        self.assertEqual(tree.focused, "R02")
        self.assertEqual(app._strategy_history_selected_record_id, "R02")

    def test_strategy_history_tree_double_click_opens_log_on_session_column(self) -> None:
        record = SimpleNamespace(record_id="R01")
        tree = _SessionTreeStub()
        tree.rows["R01"] = {"values": (), "tags": (), "text": ""}
        opened: list[bool] = []
        app = SimpleNamespace(
            _strategy_history_tree=tree,
            _strategy_history_by_id={"R01": record},
            _strategy_history_selected_record_id=None,
            open_selected_strategy_history_log=lambda: opened.append(True),
        )

        tree.identify_column = lambda _x: "#1"
        tree.identify_row = lambda _y: "R01"
        result = QuantApp._on_strategy_history_tree_double_click(app, SimpleNamespace(x=8, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(opened, [True])
        self.assertEqual(app._strategy_history_selected_record_id, "R01")

    def test_strategy_history_tree_double_click_opens_live_chart_on_symbol_column_when_session_exists(self) -> None:
        record = SimpleNamespace(record_id="R01")
        session = SimpleNamespace(session_id="S01")
        tree = _SessionTreeStub()
        tree.rows["R01"] = {"values": (), "tags": (), "text": ""}
        opened: list[str] = []
        app = SimpleNamespace(
            _strategy_history_tree=tree,
            _strategy_history_by_id={"R01": record},
            _strategy_history_selected_record_id=None,
            _session_by_history_record_id=lambda record_id: session if record_id == "R01" else None,
            open_strategy_live_chart_window=lambda session_id: opened.append(session_id),
        )

        tree.identify_column = lambda _x: "#4"
        tree.identify_row = lambda _y: "R01"
        result = QuantApp._on_strategy_history_tree_double_click(app, SimpleNamespace(x=24, y=12))

        self.assertEqual(result, "break")
        self.assertEqual(opened, ["S01"])

    def test_strategy_book_tree_double_click_hint_maps_supported_columns(self) -> None:
        self.assertEqual(QuantApp._strategy_book_tree_double_click_hint("#2"), "双击打开并定位对应交易员")
        self.assertEqual(QuantApp._strategy_book_tree_double_click_hint("#4"), "双击打开对应会话的实时K线图（若仍存在）")
        self.assertEqual(QuantApp._strategy_book_tree_double_click_hint("#9"), "双击打开对应会话的独立日志（若仍存在）")
        self.assertEqual(QuantApp._strategy_book_tree_double_click_hint("#3"), "")

    def test_strategy_book_group_tree_double_click_opens_trader_and_symbol_actions(self) -> None:
        tree = _SessionTreeStub()
        tree.rows["G01"] = {
            "values": ("apiA", "T001", "EMA Long", "ETH-USDT-SWAP", "15m", "只做多"),
            "tags": (),
            "text": "",
        }
        opened_trader: list[str] = []
        opened_chart: list[str] = []
        session = SimpleNamespace(
            session_id="S01",
            strategy_name="EMA Long",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            config=SimpleNamespace(bar="15m"),
        )
        app = SimpleNamespace(
            _strategy_book_group_tree=tree,
            sessions={"S01": session},
            open_trader_desk_window_for_trader=lambda trader_id: opened_trader.append(trader_id),
            open_strategy_live_chart_window=lambda session_id: opened_chart.append(session_id),
        )

        tree.identify_row = lambda _y: "G01"
        tree.identify_column = lambda _x: "#2"
        result = QuantApp._on_strategy_book_group_tree_double_click(app, SimpleNamespace(x=10, y=10))
        self.assertEqual(result, "break")
        self.assertEqual(opened_trader, ["T001"])

        tree.identify_column = lambda _x: "#4"
        result = QuantApp._on_strategy_book_group_tree_double_click(app, SimpleNamespace(x=30, y=10))
        self.assertEqual(result, "break")
        self.assertEqual(opened_chart, ["S01"])

    def test_strategy_book_ledger_tree_double_click_opens_trader_chart_and_log(self) -> None:
        tree = _SessionTreeStub()
        tree.rows["L01"] = {
            "values": (
                "04-28 09:00:00",
                "apiA",
                "T001",
                "EMA Long",
                "ETH-USDT-SWAP",
                "15m",
                "只做多",
                "已停止",
                "S01",
            ),
            "tags": ("S01",),
            "text": "",
        }
        opened_trader: list[str] = []
        opened_chart: list[str] = []
        opened_log: list[str] = []
        app = SimpleNamespace(
            _strategy_book_ledger_tree=tree,
            open_trader_desk_window_for_trader=lambda trader_id: opened_trader.append(trader_id),
            open_strategy_live_chart_window=lambda session_id: opened_chart.append(session_id),
            open_strategy_session_log=lambda session_id: opened_log.append(session_id),
        )

        tree.identify_row = lambda _y: "L01"
        tree.identify_column = lambda _x: "#3"
        result = QuantApp._on_strategy_book_ledger_tree_double_click(app, SimpleNamespace(x=10, y=10))
        self.assertEqual(result, "break")
        self.assertEqual(opened_trader, ["T001"])

        tree.identify_column = lambda _x: "#5"
        result = QuantApp._on_strategy_book_ledger_tree_double_click(app, SimpleNamespace(x=20, y=10))
        self.assertEqual(result, "break")
        self.assertEqual(opened_chart, ["S01"])

        tree.identify_column = lambda _x: "#9"
        result = QuantApp._on_strategy_book_ledger_tree_double_click(app, SimpleNamespace(x=40, y=10))
        self.assertEqual(result, "break")
        self.assertEqual(opened_log, ["S01"])

    def test_finish_strategy_template_import_warns_and_skips_start_when_duplicate_exists(self) -> None:
        duplicate_session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            display_status="等待信号",
            started_at=datetime(2026, 4, 23, 22, 4, 18),
            symbol="ETH-USDT-SWAP",
        )
        app = SimpleNamespace(
            _enqueue_log=MagicMock(),
            _find_duplicate_strategy_session=lambda *, api_name, config: duplicate_session,
            _focus_session_row=MagicMock(),
            _format_duplicate_launch_block_message=lambda session, imported: QuantApp._format_duplicate_launch_block_message(
                session, imported=imported
            ),
            start=MagicMock(),
        )

        with patch("okx_quant.ui.messagebox.showwarning") as showwarning, patch(
            "okx_quant.ui.messagebox.askyesno"
        ) as askyesno:
            QuantApp._finish_strategy_template_import(
                app,
                source=r"D:\qqokx\templates\eth.json",
                record=SimpleNamespace(config=self._make_config()),
                definition=SimpleNamespace(name="EMA 动态委托做多"),
                applied_api="moni",
                api_note="继续使用当前 API：moni",
            )

        showwarning.assert_called_once()
        self.assertIn("请先修改标的或切换 API 后再启动", showwarning.call_args.args[1])
        askyesno.assert_not_called()
        app.start.assert_not_called()
        app._focus_session_row.assert_called_once_with("S01")

    def test_finish_strategy_template_import_prompts_copy_guidance_before_start(self) -> None:
        app = SimpleNamespace(
            _enqueue_log=MagicMock(),
            _find_duplicate_strategy_session=lambda *, api_name, config: None,
            symbol=_Var("SOL-USDT-SWAP"),
            start=MagicMock(),
        )

        with patch("okx_quant.ui.messagebox.askyesno", return_value=False) as askyesno:
            QuantApp._finish_strategy_template_import(
                app,
                source=r"D:\qqokx\templates\sol.json",
                record=SimpleNamespace(config=self._make_config()),
                definition=SimpleNamespace(name="EMA 动态委托做多"),
                applied_api="moni",
                api_note="已自动切换到导出文件里的 API：moni",
            )

        askyesno.assert_called_once()
        self.assertIn("如需复制参数开新策略，请先改标的或切换 API，再启动。", askyesno.call_args.args[1])
        app.start.assert_not_called()


class StrategyTradeTrackingTest(TestCase):
    def test_recovery_retry_skips_paused_and_running_sessions(self) -> None:
        def session(status, running=False, reason=""):
            return SimpleNamespace(status=status, engine=SimpleNamespace(is_running=running),
                                   ended_reason=reason, stop_cleanup_in_progress=False, market_condition_paused=False)

        dispatch = MagicMock()
        app = SimpleNamespace(
            _recoverable_strategy_sessions=dict.fromkeys(["failed", "paused", "running"]),
            sessions={"failed": session("待恢复"), "paused": session("已暂停", reason="用户暂停"),
                      "running": session("待恢复", True)},
            _dispatch_auto_restore_probe=dispatch,
        )
        QuantApp._retry_pending_strategy_recovery(app)
        QuantApp._retry_pending_strategy_recovery(app)
        dispatch.assert_called_once_with("failed")

    def _make_session(self) -> SimpleNamespace:
        return SimpleNamespace(
            session_id="S01",
            history_record_id="H01",
            api_name="moni",
            strategy_id="ema_dynamic_order_long",
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            config=SimpleNamespace(
                trade_inst_id="ETH-USDT-SWAP",
                inst_id="ETH-USDT-SWAP",
                environment="demo",
                run_mode="trade",
                tp_sl_mode="exchange",
                take_profit_mode="dynamic",
                position_mode="long_short",
                signal_mode="long_only",
                strategy_id="ema_dynamic_order_long",
            ),
            active_trade=None,
            trade_count=0,
            win_count=0,
            gross_pnl_total=Decimal("0"),
            fee_total=Decimal("0"),
            funding_total=Decimal("0"),
            net_pnl_total=Decimal("0"),
            last_close_reason="",
            started_at=datetime(2026, 4, 23, 8, 0, 0),
            stopped_at=None,
            ended_reason="",
            runtime_status="待恢复",
            status="待恢复",
            runtime_state={},
            recovery_supported=True,
            recovery_root_dir=None,
            log_file_path=None,
            last_message="",
            engine=SimpleNamespace(is_running=False),
        )

    def _make_app_for_tracking(self) -> SimpleNamespace:
        app = SimpleNamespace()
        app._update_session_continuity_state = lambda session, message, observed_at: QuantApp._update_session_continuity_state(
            session, message, observed_at=observed_at
        )
        app._ensure_session_trade_runtime = lambda session, observed_at, signal_bar_at=None: QuantApp._ensure_session_trade_runtime(
            app,
            session,
            observed_at=observed_at,
            signal_bar_at=signal_bar_at,
        )
        app._start_session_trade_reconciliation = MagicMock()
        app._track_session_trade_runtime_with_observed_at = (
            lambda session, message, observed_at, allow_reconciliation=True: QuantApp._track_session_trade_runtime_with_observed_at(
                app,
                session,
                message,
                observed_at=observed_at,
                allow_reconciliation=allow_reconciliation,
            )
        )
        app._parse_strategy_log_observed_at = lambda line: QuantApp._parse_strategy_log_observed_at(line)
        app._clear_session_manual_management_state = lambda _session: None
        return app

    def test_with_session_fill_time_adds_time_only_to_fill_messages(self) -> None:
        observed_at = datetime(2026, 7, 16, 15, 36, 9)

        entry = QuantApp._with_session_fill_time(
            "本地下单成交 | ordId=1001 | 成交均价=64937",
            observed_at=observed_at,
        )
        close = QuantApp._with_session_fill_time(
            "本地止损平仓已成交 | ordId=2001 | 成交均价=63771",
            observed_at=observed_at,
        )
        duplicate = QuantApp._with_session_fill_time(
            "挂单已成交 | 成交时间=2026-07-16 15:35:00",
            observed_at=observed_at,
        )
        ordinary = QuantApp._with_session_fill_time("正在读取K线", observed_at=observed_at)

        self.assertTrue(entry.endswith("成交时间=2026-07-16 15:36:09"))
        self.assertTrue(close.endswith("成交时间=2026-07-16 15:36:09"))
        self.assertEqual(duplicate, "挂单已成交 | 成交时间=2026-07-16 15:35:00")
        self.assertEqual(ordinary, "正在读取K线")

    def test_track_session_trade_runtime_captures_entry_stop_and_close_trigger(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "2026-04-23 08:00:00 | 挂单已提交到 OKX | ordId=1001 | sCode=0 | sMsg=下单成功",
        )
        QuantApp._track_session_trade_runtime(
            app,
            session,
            "2026-04-23 08:00:00 | 委托追踪 | clOrdId=s01emaent042300000897343",
        )
        QuantApp._track_session_trade_runtime(
            app,
            session,
            "2026-04-23 08:00:00 | 挂单已成交 | ordId=1001 | 开仓价=2358.42 | 数量=0.1",
        )
        QuantApp._track_session_trade_runtime(
            app,
            session,
            "初始 OKX 止损已提交 | algoClOrdId=s01emaslg042300000897344 | 止损=2320.66 | 启动动态上移监控",
        )
        QuantApp._track_session_trade_runtime(
            app,
            session,
            "本轮持仓已结束，继续监控下一次信号。",
        )

        self.assertIsNotNone(session.active_trade)
        self.assertEqual(session.active_trade.entry_order_id, "1001")
        self.assertEqual(session.active_trade.entry_client_order_id, "s01emaent042300000897343")
        self.assertEqual(session.active_trade.entry_price, Decimal("2358.42"))
        self.assertEqual(session.active_trade.size, Decimal("0.1"))
        self.assertEqual(session.active_trade.protective_algo_cl_ord_id, "s01emaslg042300000897344")
        self.assertEqual(session.active_trade.initial_stop_price, Decimal("2320.66"))
        self.assertEqual(session.active_trade.current_stop_price, Decimal("2320.66"))
        app._start_session_trade_reconciliation.assert_called_once()

    def test_track_session_trade_runtime_starts_reconciliation_after_confirmed_close(self) -> None:
        session = self._make_session()
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            opened_logged_at=datetime(2026, 7, 12, 14, 10, 14),
            entry_order_id="1001",
            entry_client_order_id="cl-1001",
            entry_price=Decimal("1792.37"),
            size=Decimal("0.838"),
        )
        app = self._make_app_for_tracking()

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "仓位关闭已确认 | 原开仓ordId=1001 | clOrdId=cl-1001 | 开仓门禁已释放 | 结算归因中 | 开始评估下一次委托",
        )

        self.assertTrue(session.active_trade.reconciliation_started)
        app._start_session_trade_reconciliation.assert_called_once()

    def test_track_session_trade_runtime_captures_backfilled_exchange_stop(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "2026-07-07 20:00:00 | 挂单已成交 | ordId=2001 | 开仓价=80.65 | 数量=5.88",
        )
        QuantApp._track_session_trade_runtime(
            app,
            session,
            "初始 OKX 止损已补挂 | algoClOrdId=s211emaslg070713373471228 | "
            "algoId=3722161598581456896 | 止损=80.65 | 启动动态上移监控",
        )

        self.assertIsNotNone(session.active_trade)
        self.assertEqual(
            session.active_trade.protective_algo_cl_ord_id,
            "s211emaslg070713373471228",
        )
        self.assertEqual(session.active_trade.initial_stop_price, Decimal("80.65"))
        self.assertEqual(session.active_trade.current_stop_price, Decimal("80.65"))

    def test_track_session_trade_runtime_captures_pending_entry_snapshot(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "2026-04-23 08:00:00 | 准备挂单 | 方向=LONG | 开仓价=2358.42 | 数量=0.1 | 止损=2320.66",
        )

        self.assertIsNotNone(session.active_trade)
        assert session.active_trade is not None
        self.assertEqual(session.active_trade.pending_signal, "long")
        self.assertEqual(session.active_trade.pending_side, "buy")
        self.assertEqual(session.active_trade.pending_entry_reference, Decimal("2358.42"))
        self.assertEqual(session.active_trade.pending_stop_price, Decimal("2320.66"))
        self.assertEqual(session.active_trade.size, Decimal("0.1"))

    def test_track_session_trade_runtime_clears_unsubmitted_trade_after_stop_reason(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "2026-04-23 08:00:00 | 准备挂单 | 方向=LONG | 开仓价=2358.42 | 数量=0.1 | 止损=2320.66",
        )
        self.assertIsNotNone(session.active_trade)

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "策略停止，原因：OKX 动态限价挂单被交易所拒绝 | 标的=ETH-USDT-SWAP | clOrdId=s01emaent042300000897343",
        )

        self.assertIsNone(session.active_trade)

    def test_track_session_trade_runtime_starts_reconciliation_after_local_terminal_message(self) -> None:
        session = self._make_session()
        session.config.tp_sl_mode = "local_trade"
        app = self._make_app_for_tracking()

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "2026-04-23 08:00:00 | 准备本地下单 | 信号方向=SHORT | 实际下单方向=SELL | 下单标的=ETH-USDT-SWAP | 预估入场价=2358.42 | 数量=0.1张（折合0.1 ETH）",
        )
        QuantApp._track_session_trade_runtime(
            app,
            session,
            "本地下单成交 | ordId=1001 | 标的=ETH-USDT-SWAP | 方向=SELL | 成交均价=2358.42 | 成交数量=0.1张（折合0.1 ETH）",
        )
        QuantApp._track_session_trade_runtime(
            app,
            session,
            "开始本地止盈止损监控 | 触发标的=ETH-USDT-SWAP | 触发价格类型=mark | 止损=2368.42 | 止盈=2338.42",
        )
        self.assertIsNotNone(session.active_trade)
        self.assertEqual(session.active_trade.management_mode, "local_trade")
        QuantApp._track_session_trade_runtime(
            app,
            session,
            "本地止损平仓已成交 | ordId=2001 | 标的=ETH-USDT-SWAP | 方向=BUY | 成交均价=2368.42 | 成交数量=0.1张（折合0.1 ETH） | 剩余=0张（折合0 ETH）",
        )
        self.assertEqual(session.active_trade.exit_order_id, "2001")
        self.assertEqual(session.active_trade.exit_price, Decimal("2368.42"))
        self.assertEqual(session.active_trade.exit_size, Decimal("0.1"))
        self.assertEqual(session.active_trade.close_reason_hint, "本地止损触发")

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "本次本地止盈止损流程已结束。",
        )

        self.assertIsNotNone(session.active_trade)
        assert session.active_trade is not None
        self.assertTrue(session.active_trade.reconciliation_started)
        app._start_session_trade_reconciliation.assert_called_once()

    def test_track_session_trade_runtime_restores_manual_close_order_for_reconciliation(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S01-manual-1",
            opened_logged_at=datetime(2026, 9, 10, 3, 0, 32),
            entry_order_id="ENTRY-1",
            entry_price=Decimal("0.08862"),
            size=Decimal("3.17"),
        )

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "人工提前平仓已提交 | 方式=市价平仓 | ordId=MANUAL-EXIT-1 | 等待 OKX 成交确认后结算并写入策略总账本。",
        )

        self.assertEqual(session.active_trade.exit_order_id, "MANUAL-EXIT-1")
        self.assertEqual(session.active_trade.close_reason_hint, "人工提前平仓")
        self.assertEqual(session.active_trade.manual_reason, "manual_flatten")

        QuantApp._track_session_trade_runtime(app, session, "人工平仓已确认，OKX 持仓已归零。")

        self.assertTrue(session.active_trade.reconciliation_started)
        app._start_session_trade_reconciliation.assert_called_once()

    def test_track_session_trade_runtime_starts_reconciliation_when_dynamic_stop_monitor_ends_without_position(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            opened_logged_at=datetime(2026, 5, 12, 16, 52, 6),
            entry_order_id="1001",
            entry_client_order_id="s01emaent0512165206",
            entry_price=Decimal("2290.14"),
            size=Decimal("45.66"),
            protective_algo_cl_ord_id="s160emaslg051208481138002",
            initial_stop_price=Decimal("2292.33"),
            current_stop_price=Decimal("2284.11"),
        )

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "未检测到策略持仓，OKX 动态止损监控结束。",
        )

        self.assertTrue(session.active_trade.reconciliation_started)
        app._start_session_trade_reconciliation.assert_called_once()

    def test_track_session_trade_runtime_starts_reconciliation_when_dynamic_stop_is_inferred_triggered(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            opened_logged_at=datetime(2026, 5, 15, 9, 0, 20),
            entry_order_id="3566984396112191488",
            entry_price=Decimal("2291.83"),
            size=Decimal("7.77"),
            protective_algo_cl_ord_id="s166emaslg051501001329002",
            initial_stop_price=Decimal("2264.51"),
            current_stop_price=Decimal("2264.51"),
        )

        QuantApp._track_session_trade_runtime(
            app,
            session,
            "监控的止损算法单已不在挂单列表，且持仓张数已减少 7.77（基准 14.17 → 当前 6.4），推断该止损已触发，结束 OKX 动态止损监控。",
        )

        self.assertTrue(session.active_trade.reconciliation_started)
        app._start_session_trade_reconciliation.assert_called_once()

    def test_session_should_not_transition_to_recoverable_after_inferred_dynamic_stop_trigger(self) -> None:
        session = self._make_session()
        session.active_trade = StrategyTradeRuntimeState(round_id="S01-1")
        session.last_message = (
            "监控的止损算法单已不在挂单列表，且持仓张数已减少 7.77（基准 14.17 → 当前 6.4），"
            "推断该止损已触发，结束 OKX 动态止损监控。"
        )

        self.assertFalse(QuantApp._session_should_transition_to_recoverable(session))

    def test_session_should_not_transition_to_recoverable_after_pre_submit_failure(self) -> None:
        session = self._make_session()
        session.last_message = "策略停止，原因：OKX 动态限价挂单被交易所拒绝"
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            pending_entry_reference=Decimal("2358.42"),
            pending_stop_price=Decimal("2320.66"),
            size=Decimal("0.1"),
            pending_side="buy",
            pending_signal="long",
        )

        self.assertFalse(QuantApp._session_should_transition_to_recoverable(session))

    def test_session_should_not_transition_to_recoverable_after_rejected_position_takeover(self) -> None:
        session = self._make_session()
        session.last_message = (
            "策略停止，原因：拒绝接管现有持仓：交易所持仓侧与策略预期不一致"
            " | 标的=DOGE-USDT-SWAP | 预期posSide=long | 实际=short:4.19"
        )
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S34-1",
            opened_logged_at=datetime(2026, 6, 25, 16, 59, 56),
            entry_order_id="3686693011492790272",
            entry_client_order_id="s34emaent062508001352207",
            entry_price=Decimal("0.07697"),
            size=Decimal("5.4"),
            protective_algo_cl_ord_id="s34emaslg062508001352208",
            initial_stop_price=Decimal("0.07623"),
            current_stop_price=Decimal("0.07623"),
        )

        self.assertFalse(QuantApp._session_should_transition_to_recoverable(session))

    def test_restore_session_trade_runtime_from_log_recovers_initial_stop_and_latest_stop(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()

        with TemporaryDirectory() as tmp_dir:
            log_path = Path(tmp_dir) / "s01.log"
            log_path.write_text(
                "\n".join(
                    [
                        "[05-10 19:23:10] [moni] [S01 EMA ETH-USDT-SWAP] 2026-05-10 19:23:10 | 挂单已提交到 OKX | ordId=1001",
                        "[05-10 19:23:10] [moni] [S01 EMA ETH-USDT-SWAP] 2026-05-10 19:23:10 | 委托追踪 | clOrdId=s01emaent0510192310",
                        "[05-10 19:23:11] [moni] [S01 EMA ETH-USDT-SWAP] 2026-05-10 19:23:11 | 挂单已成交 | ordId=1001 | 开仓价=2358.42 | 数量=0.1",
                        "[05-10 19:23:11] [moni] [S01 EMA ETH-USDT-SWAP] 初始 OKX 止损已提交 | algoClOrdId=s01emaslg0510192311 | 止损=2320.66 | 启动动态上移监控",
                        "[05-10 19:35:00] [moni] [S01 EMA ETH-USDT-SWAP] OKX 动态止损已上移 | 当前价=2380 | 新止损=2342.10 | 下一阶段=3R",
                    ]
                ),
                encoding="utf-8",
            )
            session.log_file_path = log_path
            restored = QuantApp._restore_session_trade_runtime_from_log(app, session)

        self.assertIsNotNone(restored)
        assert restored is not None
        self.assertEqual(restored.entry_order_id, "1001")
        self.assertEqual(restored.entry_client_order_id, "s01emaent0510192310")
        self.assertEqual(restored.entry_price, Decimal("2358.42"))
        self.assertEqual(restored.size, Decimal("0.1"))
        self.assertEqual(restored.protective_algo_cl_ord_id, "s01emaslg0510192311")
        self.assertEqual(restored.initial_stop_price, Decimal("2320.66"))
        self.assertEqual(restored.current_stop_price, Decimal("2342.10"))

    def test_restore_session_trade_runtime_from_log_recovers_pending_entry_size_with_unit_suffix(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()

        with TemporaryDirectory() as tmp_dir:
            log_path = Path(tmp_dir) / "s162.log"
            log_path.write_text(
                "\n".join(
                    [
                        "[05-12 19:05:24] [moni] [S162 EMA ETH-USDT-SWAP] 2026-05-12 19:04:00 | 准备挂单 | 方向=SHORT | 第1波 | 本波第1次委托 | 开仓价=2286.34 | 数量=39.68张（折合3.968 ETH） | 止损=2288.86 | 动态止盈=初始不挂止盈",
                        "[05-12 19:05:29] [moni] [S162 EMA ETH-USDT-SWAP] 2026-05-12 19:04:00 | 挂单已提交到 OKX | ordId=3559505474231050240 | sCode=0 | sMsg=下单成功",
                        "[05-12 19:05:29] [moni] [S162 EMA ETH-USDT-SWAP] 2026-05-12 19:04:00 | 委托追踪 | clOrdId=s162emaent051211052415001",
                    ]
                ),
                encoding="utf-8",
            )
            session.log_file_path = log_path
            restored = QuantApp._restore_session_trade_runtime_from_log(app, session)

        self.assertIsNotNone(restored)
        assert restored is not None
        self.assertEqual(restored.pending_signal, "short")
        self.assertEqual(restored.pending_side, "sell")
        self.assertEqual(restored.pending_entry_reference, Decimal("2286.34"))
        self.assertEqual(restored.pending_stop_price, Decimal("2288.86"))
        self.assertEqual(restored.size, Decimal("39.68"))

    def test_restore_session_trade_runtime_from_log_does_not_reconcile_historical_closed_rounds(self) -> None:
        session = self._make_session()
        app = self._make_app_for_tracking()

        with TemporaryDirectory() as tmp_dir:
            log_path = Path(tmp_dir) / "s186.log"
            log_path.write_text(
                "\n".join(
                    [
                        "[05-24 22:12:45] [moni] [S186 EMA SOL-USDT-SWAP] 2026-05-24 22:12:45 | 准备挂单 | 方向=LONG | 开仓价=85.28 | 数量=32.25 | 止损=84.10",
                        "[05-24 22:12:46] [moni] [S186 EMA SOL-USDT-SWAP] 2026-05-24 22:12:46 | 挂单已提交到 OKX | ordId=1001",
                        "[05-24 22:12:47] [moni] [S186 EMA SOL-USDT-SWAP] 2026-05-24 22:12:47 | 挂单已成交 | ordId=1001 | 开仓价=85.28 | 数量=32.25",
                        "[05-25 04:50:24] [moni] [S186 EMA SOL-USDT-SWAP] 本轮持仓已结束，继续监控下一次信号。",
                        "[05-25 00:00:24] [moni] [S186 EMA SOL-USDT-SWAP] 准备挂单 | 方向=LONG | 开仓价=85.21 | 数量=29.41 | 止损=84.05",
                        "[05-25 00:00:25] [moni] [S186 EMA SOL-USDT-SWAP] 挂单已提交到 OKX | ordId=1002",
                        "[05-25 00:00:26] [moni] [S186 EMA SOL-USDT-SWAP] 挂单已成交 | ordId=1002 | 开仓价=85.21 | 数量=29.41",
                        "[05-25 04:50:24] [moni] [S186 EMA SOL-USDT-SWAP] 本轮持仓已结束，继续监控下一次信号。",
                    ]
                ),
                encoding="utf-8",
            )
            session.log_file_path = log_path
            restored = QuantApp._restore_session_trade_runtime_from_log(app, session)

        self.assertIsNone(restored)
        app._start_session_trade_reconciliation.assert_not_called()

    def test_recover_session_starts_exchange_dynamic_takeover_when_position_exists(self) -> None:
        session = self._make_session()
        start_custom = MagicMock()
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=start_custom,
            _get_instrument_with_retry=lambda _inst_id: Instrument(
                inst_id="ETH-USDT-SWAP",
                inst_type="SWAP",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                state="live",
            ),
            _monitor_exchange_dynamic_stop=MagicMock(),
            _monitor_exchange_managed_position_until_closed=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
        )
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            opened_logged_at=datetime(2026, 5, 10, 19, 23, 11),
            entry_order_id="1001",
            entry_client_order_id="s01emaent0510192310",
            entry_price=Decimal("2358.42"),
            size=Decimal("0.1"),
            protective_algo_cl_ord_id="s01emaslg0510192311",
            initial_stop_price=Decimal("2320.66"),
            current_stop_price=Decimal("2342.10"),
        )

        credentials = SimpleNamespace(profile_name="moni")
        position = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("0.1"),
            avail_position=Decimal("0.1"),
            avg_price=Decimal("2358.42"),
            mark_price=Decimal("2360"),
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy=None,
            last_price=Decimal("2361"),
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

        app = SimpleNamespace(
            sessions={"S01": session},
            _recoverable_strategy_sessions={},
            _credentials_for_profile_or_none=lambda _api_name: credentials,
            _restore_session_trade_runtime_from_log=lambda session_: session_.active_trade,
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [position],
            _select_recoverable_live_position=lambda *_args, **_kwargs: position,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=lambda *_args, **_kwargs: None,
            _build_recoverable_strategy_session_record=lambda session_: SimpleNamespace(session_id=session_.session_id, api_name=session_.api_name),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        result = QuantApp._recover_session(app, "S01", auto=False)

        self.assertTrue(result)
        self.assertEqual(session.status, "恢复中")
        self.assertEqual(session.runtime_status, "恢复持仓接管中")
        start_custom.assert_called_once()

    def test_recover_session_falls_back_to_managed_monitor_without_log_snapshot_or_protective_order(self) -> None:
        session = self._make_session()
        start_custom = MagicMock()
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=start_custom,
            _get_instrument_with_retry=lambda _inst_id: Instrument(
                inst_id="ETH-USDT-SWAP",
                inst_type="SWAP",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                state="live",
            ),
            _monitor_exchange_dynamic_stop=MagicMock(),
            _monitor_exchange_managed_position_until_closed=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
        )

        credentials = SimpleNamespace(profile_name="moni")
        position = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("0.1"),
            avail_position=Decimal("0.1"),
            avg_price=Decimal("2358.42"),
            mark_price=Decimal("2360"),
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy=None,
            last_price=Decimal("2361"),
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

        app = SimpleNamespace(
            sessions={"S01": session},
            _recoverable_strategy_sessions={},
            _credentials_for_profile_or_none=lambda _api_name: credentials,
            _restore_session_trade_runtime_from_log=lambda _session: None,
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [position],
            _select_recoverable_live_position=lambda *_args, **_kwargs: position,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=lambda *_args, **_kwargs: None,
            _build_recoverable_strategy_session_record=lambda session_: SimpleNamespace(session_id=session_.session_id, api_name=session_.api_name),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        result = QuantApp._recover_session(app, "S01", auto=False)

        self.assertTrue(result)
        self.assertIsNotNone(session.active_trade)
        self.assertEqual(session.active_trade.entry_price, Decimal("2358.42"))
        self.assertEqual(session.active_trade.size, Decimal("0.1"))
        self.assertEqual(session.ended_reason, "恢复为托管持仓监控")
        start_custom.assert_called_once()

    def test_recover_session_restores_local_trade_monitor_for_slope_short_position(self) -> None:
        session = self._make_session()
        session.strategy_id = STRATEGY_EMA55_SLOPE_SHORT_ID
        session.symbol = "SOL-USDT-SWAP"
        session.config = StrategyConfig(
            inst_id="SOL-USDT-SWAP",
            trade_inst_id="SOL-USDT-SWAP",
            bar="1H",
            ema_type="ma",
            ema_period=20,
            trend_ema_period=20,
            big_ema_period=0,
            entry_reference_ema_period=55,
            atr_period=15,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
            risk_amount=Decimal("4"),
            tp_sl_mode="local_trade",
            take_profit_mode="dynamic",
        )
        local_monitor = MagicMock()
        managed_monitor = MagicMock()
        dynamic_monitor = MagicMock()

        class _StopEvent:
            def __init__(self) -> None:
                self.stopped = False

            def is_set(self) -> bool:
                return self.stopped

            def set(self) -> None:
                self.stopped = True

        stop_event = _StopEvent()
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=lambda func, **_kwargs: func(),
            _stop_event=stop_event,
            _get_instrument_with_retry=lambda _inst_id: Instrument(
                inst_id="SOL-USDT-SWAP",
                inst_type="SWAP",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                state="live",
            ),
            _monitor_ema55_slope_short_local_exit=local_monitor,
            _monitor_exchange_dynamic_stop=dynamic_monitor,
            _monitor_exchange_managed_position_until_closed=managed_monitor,
            _monitor_local_exit_v2=MagicMock(),
            _run=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
        )
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S14-1",
            opened_logged_at=datetime(2026, 6, 18, 4, 0, 11),
            entry_order_id="3664949666738397184",
            entry_client_order_id="s14stgent061720001136601",
            entry_price=Decimal("71.56"),
            size=Decimal("3.09"),
            pending_signal="short",
            pending_side="sell",
            initial_stop_price=Decimal("73.5"),
            current_stop_price=Decimal("73.5"),
            pending_take_profit=Decimal("67.68"),
        )
        position = OkxPosition(
            inst_id="SOL-USDT-SWAP",
            inst_type="SWAP",
            pos_side="short",
            mgn_mode="cross",
            position=Decimal("3.09"),
            avail_position=Decimal("3.09"),
            avg_price=Decimal("71.56"),
            mark_price=Decimal("72"),
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy=None,
            last_price=Decimal("72"),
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
        app = SimpleNamespace(
            root=SimpleNamespace(after=lambda _delay, callback: callback()),
            sessions={"S01": session},
            _recoverable_strategy_sessions={},
            _credentials_for_profile_or_none=lambda _api_name: SimpleNamespace(profile_name="moni"),
            _restore_session_trade_runtime_from_log=lambda session_: session_.active_trade,
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [position],
            _select_recoverable_live_position=lambda *_args, **_kwargs: position,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=MagicMock(side_effect=AssertionError("local_trade should not look for algo order")),
            _build_recoverable_strategy_session_record=lambda session_: SimpleNamespace(session_id=session_.session_id, api_name=session_.api_name),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        result = QuantApp._recover_session(app, "S01", auto=False)

        self.assertTrue(result)
        local_monitor.assert_called_once()
        dynamic_monitor.assert_not_called()
        managed_monitor.assert_not_called()
        session.engine._logger.assert_any_call(
            "检测到现有 OKX 仓位，开始恢复本地止盈止损监控"
            " | 标的=SOL-USDT-SWAP | 方向=SHORT | 数量=3.09 | 当前止损=73.5 | 止盈=67.68"
        )

    def test_recover_session_prefers_local_trade_management_mode_over_exchange_config(self) -> None:
        session = self._make_session()
        session.strategy_id = STRATEGY_EMA55_SLOPE_SHORT_ID
        session.symbol = "SOL-USDT-SWAP"
        session.config = StrategyConfig(
            inst_id="SOL-USDT-SWAP",
            trade_inst_id="SOL-USDT-SWAP",
            bar="1H",
            ema_type="ma",
            ema_period=20,
            trend_ema_period=20,
            big_ema_period=0,
            entry_reference_ema_period=55,
            atr_period=15,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
            risk_amount=Decimal("4"),
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
        )
        local_monitor = MagicMock()
        managed_monitor = MagicMock()
        dynamic_monitor = MagicMock()

        class _StopEvent:
            def __init__(self) -> None:
                self.stopped = False

            def is_set(self) -> bool:
                return self.stopped

            def set(self) -> None:
                self.stopped = True

        stop_event = _StopEvent()
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=lambda func, **_kwargs: func(),
            _stop_event=stop_event,
            _get_instrument_with_retry=lambda _inst_id: Instrument(
                inst_id="SOL-USDT-SWAP",
                inst_type="SWAP",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                state="live",
            ),
            _monitor_ema55_slope_short_local_exit=local_monitor,
            _monitor_exchange_dynamic_stop=dynamic_monitor,
            _monitor_exchange_managed_position_until_closed=managed_monitor,
            _monitor_local_exit_v2=MagicMock(),
            _run=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
        )
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S14-1",
            opened_logged_at=datetime(2026, 6, 18, 4, 0, 11),
            entry_order_id="3664949666738397184",
            entry_client_order_id="s14stgent061720001136601",
            entry_price=Decimal("71.56"),
            size=Decimal("3.09"),
            pending_signal="short",
            pending_side="sell",
            initial_stop_price=Decimal("73.5"),
            current_stop_price=Decimal("73.5"),
            pending_take_profit=Decimal("67.68"),
            management_mode="local_trade",
        )
        position = OkxPosition(
            inst_id="SOL-USDT-SWAP",
            inst_type="SWAP",
            pos_side="short",
            mgn_mode="cross",
            position=Decimal("3.09"),
            avail_position=Decimal("3.09"),
            avg_price=Decimal("71.56"),
            mark_price=Decimal("72"),
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy=None,
            last_price=Decimal("72"),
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
        app = SimpleNamespace(
            root=SimpleNamespace(after=lambda _delay, callback: callback()),
            sessions={"S01": session},
            _recoverable_strategy_sessions={},
            _credentials_for_profile_or_none=lambda _api_name: SimpleNamespace(profile_name="moni"),
            _restore_session_trade_runtime_from_log=lambda session_: session_.active_trade,
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [position],
            _select_recoverable_live_position=lambda *_args, **_kwargs: position,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=MagicMock(side_effect=AssertionError("local_trade should not look for algo order")),
            _build_recoverable_strategy_session_record=lambda session_: SimpleNamespace(session_id=session_.session_id, api_name=session_.api_name),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        result = QuantApp._recover_session(app, "S01", auto=False)

        self.assertTrue(result)
        local_monitor.assert_called_once()
        dynamic_monitor.assert_not_called()
        managed_monitor.assert_not_called()

    def test_recover_session_starts_pending_order_takeover_when_order_is_still_live(self) -> None:
        session = self._make_session()
        start_custom = MagicMock()
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=start_custom,
            _get_order_with_retry=lambda *_args, **_kwargs: OkxOrderStatus(
                ord_id="1001",
                state="live",
                side="buy",
                ord_type="limit",
                price=Decimal("2358.42"),
                avg_price=None,
                size=Decimal("0.1"),
                filled_size=Decimal("0"),
                raw={},
            ),
            _get_instrument_with_retry=lambda _inst_id: Instrument(
                inst_id="ETH-USDT-SWAP",
                inst_type="SWAP",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                state="live",
            ),
            resume_dynamic_exchange_pending_order=MagicMock(),
            _monitor_exchange_dynamic_stop=MagicMock(),
            _monitor_exchange_managed_position_until_closed=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
            _stop_event=SimpleNamespace(set=lambda: None),
        )
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            signal_bar_at=datetime(2026, 5, 12, 14, 28, 0),
            entry_order_id="1001",
            entry_client_order_id="s01emaent0512142800",
            size=Decimal("0.1"),
            pending_entry_reference=Decimal("2358.42"),
            pending_stop_price=Decimal("2320.66"),
            pending_side="buy",
            pending_signal="long",
        )

        credentials = SimpleNamespace(profile_name="moni")
        app = SimpleNamespace(
            sessions={"S01": session},
            _recoverable_strategy_sessions={},
            _credentials_for_profile_or_none=lambda _api_name: credentials,
            _restore_session_trade_runtime_from_log=lambda session_: session_.active_trade,
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [],
            _select_recoverable_live_position=lambda *_args, **_kwargs: None,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=lambda *_args, **_kwargs: None,
            _build_recoverable_strategy_session_record=lambda session_: SimpleNamespace(session_id=session_.session_id, api_name=session_.api_name),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        result = QuantApp._recover_session(app, "S01", auto=False)

        self.assertTrue(result)
        self.assertEqual(session.status, "恢复中")
        self.assertEqual(session.runtime_status, "恢复挂单接管中")
        start_custom.assert_called_once()

    def test_recover_session_prefers_pending_order_takeover_over_existing_account_position(self) -> None:
        session = self._make_session()
        session.log_prefix = "[S204]"
        start_custom = MagicMock()
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=start_custom,
            _get_order_with_retry=lambda *_args, **_kwargs: OkxOrderStatus(
                ord_id="1001",
                state="live",
                side="buy",
                ord_type="limit",
                price=Decimal("74.19"),
                avg_price=None,
                size=Decimal("4.39"),
                filled_size=Decimal("0"),
                raw={},
            ),
            _get_instrument_with_retry=lambda _inst_id: Instrument(
                inst_id="SOL-USDT-SWAP",
                inst_type="SWAP",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                state="live",
            ),
            resume_dynamic_exchange_pending_order=MagicMock(),
            _monitor_exchange_dynamic_stop=MagicMock(),
            _monitor_exchange_managed_position_until_closed=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
            _stop_event=SimpleNamespace(set=lambda: None),
        )
        session.strategy_id = "ema_dynamic_order_long"
        session.symbol = "SOL-USDT-SWAP"
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S204-2",
            signal_bar_at=datetime(2026, 7, 1, 12, 0, 0),
            entry_order_id="3703725413511553024",
            entry_client_order_id="s204emaent070105001451509",
            size=Decimal("4.39"),
            pending_entry_reference=Decimal("74.19"),
            pending_stop_price=Decimal("73.28"),
            pending_side="buy",
            pending_signal="long",
        )
        external_position = OkxPosition(
            inst_id="SOL-USDT-SWAP",
            inst_type="SWAP",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("4.3"),
            avail_position=Decimal("4.3"),
            avg_price=Decimal("72.14"),
            mark_price=Decimal("75.20"),
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy=None,
            last_price=Decimal("75.20"),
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

        credentials = SimpleNamespace(profile_name="moni")
        app = SimpleNamespace(
            sessions={"S204": session},
            _recoverable_strategy_sessions={},
            _credentials_for_profile_or_none=lambda _api_name: credentials,
            _restore_session_trade_runtime_from_log=lambda session_: session_.active_trade,
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [external_position],
            _select_recoverable_live_position=lambda *_args, **_kwargs: external_position,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=lambda *_args, **_kwargs: None,
            _build_recoverable_strategy_session_record=lambda session_: SimpleNamespace(session_id=session_.session_id, api_name=session_.api_name),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        result = QuantApp._recover_session(app, "S204", auto=False)

        self.assertTrue(result)
        self.assertEqual(session.status, "恢复中")
        self.assertEqual(session.runtime_status, "恢复挂单接管中")
        start_custom.assert_called_once()
        session.engine._monitor_exchange_dynamic_stop.assert_not_called()
        session.engine._monitor_exchange_managed_position_until_closed.assert_not_called()

    def test_recover_session_rejects_unmatched_live_position_without_fill_evidence(self) -> None:
        session = self._make_session()
        session.log_prefix = "[S204]"
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=MagicMock(),
            _get_order_with_retry=lambda *_args, **_kwargs: OkxOrderStatus(
                ord_id="1001",
                state="canceled",
                side="buy",
                ord_type="limit",
                price=Decimal("74.19"),
                avg_price=None,
                size=Decimal("4.39"),
                filled_size=Decimal("0"),
                raw={},
            ),
            _get_instrument_with_retry=MagicMock(),
            resume_dynamic_exchange_pending_order=MagicMock(),
            _monitor_exchange_dynamic_stop=MagicMock(),
            _monitor_exchange_managed_position_until_closed=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
            _stop_event=SimpleNamespace(set=lambda: None),
        )
        session.strategy_id = "ema_dynamic_order_long"
        session.symbol = "SOL-USDT-SWAP"
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S204-2",
            signal_bar_at=datetime(2026, 7, 1, 12, 0, 0),
            entry_order_id="3703725413511553024",
            entry_client_order_id="s204emaent070105001451509",
            size=Decimal("4.39"),
            pending_entry_reference=Decimal("74.19"),
            pending_stop_price=Decimal("73.28"),
            pending_side="buy",
            pending_signal="long",
        )
        external_position = OkxPosition(
            inst_id="SOL-USDT-SWAP",
            inst_type="SWAP",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("4.3"),
            avail_position=Decimal("4.3"),
            avg_price=Decimal("72.14"),
            mark_price=Decimal("75.20"),
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy=None,
            last_price=Decimal("75.20"),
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

        credentials = SimpleNamespace(profile_name="moni")
        app = SimpleNamespace(
            sessions={"S204": session},
            _recoverable_strategy_sessions={},
            _credentials_for_profile_or_none=lambda _api_name: credentials,
            _restore_session_trade_runtime_from_log=lambda session_: session_.active_trade,
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [external_position],
            _select_recoverable_live_position=lambda *_args, **_kwargs: external_position,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=lambda *_args, **_kwargs: None,
            _build_recoverable_strategy_session_record=lambda session_: SimpleNamespace(session_id=session_.session_id, api_name=session_.api_name),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        result = QuantApp._recover_session(app, "S204", auto=False)

        self.assertFalse(result)
        self.assertEqual(session.status, "已停止")
        self.assertEqual(session.runtime_status, "已停止")
        self.assertIn("拒绝接管现有持仓", session.ended_reason)

    def test_recover_session_restarts_signal_monitoring_when_trade_is_idle(self) -> None:
        session = self._make_session()
        start_custom = MagicMock()
        session.active_trade = None
        session.log_prefix = "[S01]"
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=start_custom,
            _run=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
            _stop_event=SimpleNamespace(is_set=lambda: False, set=lambda: None),
        )

        credentials = SimpleNamespace(profile_name="moni")
        app = SimpleNamespace(
            sessions={"S01": session},
            _recoverable_strategy_sessions={},
            _build_recoverable_strategy_session_record=lambda _session: None,
            _credentials_for_profile_or_none=lambda _api_name: credentials,
            _restore_session_trade_runtime_from_log=lambda _session: None,
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [],
            _select_recoverable_live_position=lambda *_args, **_kwargs: None,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=lambda *_args, **_kwargs: None,
            _strategy_session_supports_position_recovery=lambda config: QuantApp._strategy_session_supports_position_recovery(config),
            _restart_recoverable_signal_monitoring=lambda session_, credentials_: QuantApp._restart_recoverable_signal_monitoring(
                app,
                session_,
                credentials_,
            ),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
            root=SimpleNamespace(after=lambda _delay, callback: callback()),
        )

        result = QuantApp._recover_session(app, "S01", auto=False)

        self.assertTrue(result)
        self.assertEqual(session.status, "恢复中")
        self.assertEqual(session.runtime_status, "恢复信号监听中")
        start_custom.assert_called_once()

    def test_recover_session_restarts_idle_trade_even_with_local_tp_sl_mode(self) -> None:
        session = self._make_session()
        session.config.tp_sl_mode = "local"
        session.active_trade = None
        session.log_prefix = "[S01]"
        start_custom = MagicMock()
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=start_custom,
            _run=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
            _stop_event=SimpleNamespace(is_set=lambda: False, set=lambda: None),
        )

        credentials = SimpleNamespace(profile_name="moni")
        app = SimpleNamespace(
            sessions={"S01": session},
            _recoverable_strategy_sessions={},
            _build_recoverable_strategy_session_record=lambda _session: None,
            _credentials_for_profile_or_none=lambda _api_name: credentials,
            _restore_session_trade_runtime_from_log=lambda _session: None,
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [],
            _select_recoverable_live_position=lambda *_args, **_kwargs: None,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=lambda *_args, **_kwargs: None,
            _strategy_session_supports_position_recovery=lambda config: QuantApp._strategy_session_supports_position_recovery(config),
            _restart_recoverable_signal_monitoring=lambda session_, credentials_: QuantApp._restart_recoverable_signal_monitoring(
                app,
                session_,
                credentials_,
            ),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
            root=SimpleNamespace(after=lambda _delay, callback: callback()),
        )

        result = QuantApp._recover_session(app, "S01", auto=False)

        self.assertTrue(result)
        self.assertEqual(session.status, "恢复中")
        self.assertEqual(session.runtime_status, "恢复信号监听中")
        start_custom.assert_called_once()

    def test_restart_recoverable_signal_monitoring_reapplies_slope_same_bar_block(self) -> None:
        session = self._make_session()
        session.strategy_id = STRATEGY_EMA55_SLOPE_SHORT_ID
        session.config.strategy_id = STRATEGY_EMA55_SLOPE_SHORT_ID
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            signal_bar_at=datetime(2026, 7, 6, 22, 0, 0),
            opened_logged_at=datetime(2026, 7, 6, 21, 0, 20),
            closed_logged_at=datetime(2026, 7, 6, 23, 44, 28),
        )
        session.log_prefix = "[S01]"
        start_custom = MagicMock()
        mark_same_bar_block = MagicMock()
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=start_custom,
            _run=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
            _mark_ema55_slope_same_bar_reentry_block=mark_same_bar_block,
            _stop_event=SimpleNamespace(is_set=lambda: False, set=lambda: None),
        )
        credentials = SimpleNamespace(profile_name="moni")
        app = SimpleNamespace(
            _remove_recoverable_strategy_session=MagicMock(),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _log_session_message=MagicMock(),
            root=SimpleNamespace(after=lambda _delay, callback: callback()),
        )

        result = QuantApp._restart_recoverable_signal_monitoring(app, session, credentials)

        self.assertTrue(result)
        mark_same_bar_block.assert_called_once_with(
            credentials,
            session.config,
            candle_ts=int(datetime(2026, 7, 6, 22, 0, 0).timestamp() * 1000),
        )
        start_custom.assert_called_once()

    def test_recovery_main_loop_config_disables_startup_chase(self) -> None:
        session = self._make_session()
        session.config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("1.5"),
            atr_take_multiplier=Decimal("1.5"),
            order_size=Decimal("0"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            startup_chase_current_signal=True,
        )

        recovery_config = QuantApp._recovery_main_loop_config(session)

        self.assertTrue(session.config.startup_chase_current_signal)
        self.assertFalse(recovery_config.startup_chase_current_signal)

    def test_session_can_auto_migrate_on_close_only_allows_active_trade_for_exchange_mode(self) -> None:
        idle_signal = self._make_session()
        idle_signal.config.run_mode = "signal_only"
        idle_signal.config.tp_sl_mode = "local"
        idle_signal.active_trade = None
        idle_signal.recovery_supported = True

        active_local = self._make_session()
        active_local.config.run_mode = "trade"
        active_local.config.tp_sl_mode = "local"
        active_local.active_trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            opened_logged_at=datetime(2026, 4, 23, 8, 0, 0),
        )
        active_local.recovery_supported = True

        active_exchange = self._make_session()
        active_exchange.config.run_mode = "trade"
        active_exchange.config.tp_sl_mode = "exchange"
        active_exchange.active_trade = StrategyTradeRuntimeState(
            round_id="S02-1",
            opened_logged_at=datetime(2026, 4, 23, 8, 0, 0),
        )
        active_exchange.recovery_supported = True

        app = SimpleNamespace(
            _strategy_session_supports_position_recovery=lambda config: QuantApp._strategy_session_supports_position_recovery(config)
        )

        self.assertTrue(QuantApp._session_can_auto_migrate_on_close(app, idle_signal))
        self.assertFalse(QuantApp._session_can_auto_migrate_on_close(app, active_local))
        self.assertTrue(QuantApp._session_can_auto_migrate_on_close(app, active_exchange))

    def test_attempt_auto_restore_recoverable_sessions_logs_summary(self) -> None:
        running_session = self._make_session()
        running_session.session_id = "S01"
        running_session.symbol = "BTC-USDT-SWAP"
        running_session.status = "运行中"
        running_session.engine = SimpleNamespace(is_running=True)

        restoring_session = self._make_session()
        restoring_session.session_id = "S02"
        restoring_session.symbol = "ETH-USDT-SWAP"
        restoring_session.status = "恢复中"
        restoring_session.engine = SimpleNamespace(is_running=True)

        pending_session = self._make_session()
        pending_session.session_id = "S03"
        pending_session.symbol = "SOL-USDT-SWAP"
        pending_session.status = "待恢复"
        pending_session.engine = SimpleNamespace(is_running=False)

        stopped_session = self._make_session()
        stopped_session.session_id = "S04"
        stopped_session.symbol = "DOGE-USDT-SWAP"
        stopped_session.status = "已停止"
        stopped_session.engine = SimpleNamespace(is_running=False)

        app = SimpleNamespace(
            sessions={
                "S01": running_session,
                "S02": restoring_session,
                "S03": pending_session,
                "S04": stopped_session,
            },
            _recoverable_strategy_sessions={key: object() for key in ("S01", "S02", "S03", "S04")},
            _recover_session=lambda session_id, auto: False if session_id == "S04" else True,
            _auto_restore_summary_label=lambda session_id: QuantApp._auto_restore_summary_label(app, session_id),
            _enqueue_log=MagicMock(),
        )

        QuantApp._attempt_auto_restore_recoverable_sessions(app)

        logged = app._enqueue_log.call_args[0][0]
        self.assertIn("程序升级后自动迁移结果", logged)
        self.assertIn("已切回运行 1 条", logged)
        self.assertIn("仍在恢复中 1 条", logged)
        self.assertIn("仍待恢复 1 条", logged)
        self.assertIn("未迁移成功 1 条", logged)

    def test_attempt_auto_restore_recoverable_sessions_dispatches_background_probes_when_root_exists(self) -> None:
        app = SimpleNamespace(
            root=SimpleNamespace(after=MagicMock()),
            _recoverable_strategy_sessions={key: object() for key in ("S01", "S02")},
            _dispatch_auto_restore_probe=MagicMock(),
        )

        QuantApp._attempt_auto_restore_recoverable_sessions(app)

        self.assertEqual(app._auto_restore_batch_session_ids, ["S01", "S02"])
        self.assertEqual(app._auto_restore_batch_pending, {"S01", "S02"})
        self.assertEqual(app._dispatch_auto_restore_probe.call_count, 2)
        self.assertEqual(app._dispatch_auto_restore_probe.call_args_list[0].args, ("S01",))
        self.assertEqual(app._dispatch_auto_restore_probe.call_args_list[1].args, ("S02",))

    def test_apply_auto_restore_probe_result_records_probe_failure_reason(self) -> None:
        session = self._make_session()
        session.session_id = "S07"
        session.status = "待恢复"
        session.runtime_status = "待恢复"
        session.stopped_at = None

        app = SimpleNamespace(
            sessions={"S07": session},
            _auto_restore_batch_pending={"S07"},
            _auto_restore_batch_session_ids=["S07"],
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
            _auto_restore_summary_label=lambda session_id: QuantApp._auto_restore_summary_label(app, session_id),
        )

        QuantApp._apply_auto_restore_probe_result(
            app,
            "S07",
            {"ready": False, "reason": "自动恢复探测失败：模拟异常"},
        )

        self.assertEqual(session.ended_reason, "自动恢复探测失败：模拟异常")
        self.assertEqual(session.status, "待恢复")
        self.assertEqual(session.runtime_status, "待恢复")
        self.assertIsNotNone(session.stopped_at)
        app._upsert_session_row.assert_called_once_with(session)
        app._sync_strategy_history_from_session.assert_called_once_with(session)
        app._log_session_message.assert_called_once_with(session, "自动恢复探测失败：模拟异常")

    def test_recover_session_auto_restore_uses_cached_probe_without_repeating_network_queries(self) -> None:
        session = self._make_session()
        start_custom = MagicMock()
        trade_instrument = Instrument(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.01"),
            min_size=Decimal("0.01"),
            state="live",
        )
        session.engine = SimpleNamespace(
            is_running=False,
            start_custom=start_custom,
            _get_instrument_with_retry=MagicMock(side_effect=AssertionError("should use cached instrument")),
            _monitor_exchange_dynamic_stop=MagicMock(),
            _monitor_exchange_managed_position_until_closed=MagicMock(),
            _logger=MagicMock(),
            _notify_error=MagicMock(),
        )
        trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            opened_logged_at=datetime(2026, 5, 10, 19, 23, 11),
            entry_order_id="1001",
            entry_client_order_id="s01emaent0510192310",
            entry_price=Decimal("2358.42"),
            size=Decimal("0.1"),
        )
        position = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("0.1"),
            avail_position=Decimal("0.1"),
            avg_price=Decimal("2358.42"),
            mark_price=Decimal("2360"),
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy=None,
            last_price=Decimal("2361"),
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
        probe = {
            "ready": True,
            "credentials": SimpleNamespace(profile_name="moni"),
            "trade_inst_id": "ETH-USDT-SWAP",
            "inst_type": "SWAP",
            "live_position": position,
            "trade": trade,
            "supports_position_recovery": True,
            "trade_instrument_checked": True,
            "trade_instrument": trade_instrument,
            "direction": "long",
            "protective_order_checked": True,
            "protective_order": None,
        }
        app = SimpleNamespace(
            sessions={"S01": session},
            _recoverable_strategy_sessions={},
            _auto_restore_probe_cache={"S01": probe},
            _credentials_for_profile_or_none=MagicMock(side_effect=AssertionError("should use cached credentials")),
            _restore_session_trade_runtime_from_log=MagicMock(side_effect=AssertionError("should use cached trade")),
            _find_recovery_claim_conflict=lambda session_id, trade: None,
            _load_recoverable_live_positions=MagicMock(side_effect=AssertionError("should use cached positions")),
            _select_recoverable_live_position=MagicMock(side_effect=AssertionError("should use cached positions")),
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=MagicMock(side_effect=AssertionError("should use cached protective order")),
            _build_recoverable_strategy_session_record=lambda session_: SimpleNamespace(session_id=session_.session_id, api_name=session_.api_name),
            _strategy_session_supports_position_recovery=lambda config: True,
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        result = QuantApp._recover_session(app, "S01", auto=True)

        self.assertTrue(result)
        self.assertEqual(session.status, "恢复中")
        self.assertEqual(session.runtime_status, "恢复托管持仓中")
        self.assertEqual(session.ended_reason, "恢复为托管持仓监控")
        self.assertEqual(app._auto_restore_probe_cache, {})
        start_custom.assert_called_once()

    def test_recover_session_skips_when_another_running_session_already_claims_same_algo_order(self) -> None:
        session = self._make_session()
        session.active_trade = StrategyTradeRuntimeState(
            round_id="S160-1",
            opened_logged_at=datetime(2026, 5, 12, 16, 52, 6),
            entry_order_id="1001",
            entry_client_order_id="s160emaent051208481138001",
            entry_price=Decimal("2290.14"),
            size=Decimal("45.66"),
            protective_algo_cl_ord_id="s160emaslg051208481138002",
            initial_stop_price=Decimal("2292.33"),
            current_stop_price=Decimal("2284.11"),
        )
        session.log_prefix = "[S160]"
        running_session = self._make_session()
        running_session.session_id = "S161"
        running_session.status = "运行中"
        running_session.engine = SimpleNamespace(is_running=True)
        running_session.log_prefix = "[S161]"
        running_session.active_trade = StrategyTradeRuntimeState(
            round_id="S161-1",
            opened_logged_at=datetime(2026, 5, 12, 16, 52, 6),
            entry_order_id="2001",
            entry_client_order_id="s161emaent051208481138001",
            entry_price=Decimal("2290.14"),
            size=Decimal("45.66"),
            protective_algo_cl_ord_id="s160emaslg051208481138002",
            initial_stop_price=Decimal("2292.33"),
            current_stop_price=Decimal("2284.11"),
        )

        credentials = SimpleNamespace(profile_name="moni")
        app = SimpleNamespace(
            sessions={"S160": session, "S161": running_session},
            _recoverable_strategy_sessions={},
            _credentials_for_profile_or_none=lambda _api_name: credentials,
            _restore_session_trade_runtime_from_log=lambda session_: session_.active_trade,
            _recovery_claim_tokens=lambda trade: QuantApp._recovery_claim_tokens(trade),
            _load_recoverable_live_positions=lambda *_args, **_kwargs: [],
            _select_recoverable_live_position=lambda *_args, **_kwargs: None,
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
            _find_recoverable_protective_order=lambda *_args, **_kwargs: None,
            _find_recovery_claim_conflict=lambda session_id, trade: QuantApp._find_recovery_claim_conflict(app, session_id, trade),
            _build_recoverable_strategy_session_record=lambda session_: SimpleNamespace(session_id=session_.session_id, api_name=session_.api_name),
            _upsert_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _remove_recoverable_strategy_session=MagicMock(),
            _log_session_message=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        result = QuantApp._recover_session(app, "S160", auto=False)

        self.assertFalse(result)
        self.assertEqual(session.status, "已停止")
        self.assertIn("S161", session.ended_reason)

    def test_select_recoverable_live_position_requires_matching_direction_when_strategy_is_directional(self) -> None:
        session = self._make_session()
        session.strategy_id = "ema_dynamic_order_long"
        session.config = SimpleNamespace(
            trade_inst_id="ETH-USDT-SWAP",
            inst_id="ETH-USDT-SWAP",
            signal_mode="long_only",
        )
        short_position = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="short",
            mgn_mode="cross",
            position=Decimal("-45.66"),
            avail_position=Decimal("-45.66"),
            avg_price=Decimal("2290.14"),
            mark_price=Decimal("2288"),
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy=None,
            last_price=Decimal("2288"),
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
        app = SimpleNamespace(
            _recoverable_position_direction=lambda position_: QuantApp._recoverable_position_direction(position_),
        )

        selected = QuantApp._select_recoverable_live_position(app, session, [short_position])

        self.assertIsNone(selected)

    def test_session_runtime_heartbeat_expected_ignores_entry_monitoring_phase(self) -> None:
        session = self._make_session()
        session.active_trade = StrategyTradeRuntimeState(round_id="S01-1")
        session.runtime_status = "开仓监控中"
        session.last_runtime_heartbeat_label = ""

        self.assertFalse(QuantApp._session_runtime_heartbeat_expected(session))

    def test_session_runtime_heartbeat_expected_accepts_position_monitoring_phase(self) -> None:
        session = self._make_session()
        session.active_trade = StrategyTradeRuntimeState(round_id="S01-1")
        session.runtime_status = "持仓监控中"
        session.last_runtime_heartbeat_label = ""

        self.assertTrue(QuantApp._session_runtime_heartbeat_expected(session))

    def test_handle_stopped_watcher_pauses_trader_on_unexpected_stop(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T001",
            template_payload={"strategy_id": "ema_dynamic_long"},
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
        )
        run = TraderRunState(trader_id="T001", status="running")
        slot = TraderSlotRecord(
            slot_id="slot-1",
            trader_id="T001",
            session_id="S01",
            api_name="moni",
            strategy_name="EMA",
            symbol="BTC-USDT-SWAP",
            status="watching",
        )
        events: list[tuple[str, str, str]] = []
        app = SimpleNamespace(
            _trader_desk_slot_for_session=lambda session_id, trader_slot_id="": slot,
            _trader_desk_run_by_id=lambda trader_id, create=False: run,
            _trader_desk_draft_by_id=lambda trader_id: draft,
            _session_stop_reason_text=lambda session: QuantApp._session_stop_reason_text(session),
            _expected_trader_stop_reason=lambda reason: QuantApp._expected_trader_stop_reason(reason),
            _trader_desk_add_event=lambda trader_id, message, level="info": events.append((trader_id, level, message)),
            _save_trader_desk_snapshot=MagicMock(),
            _ensure_trader_watcher=MagicMock(),
        )
        session = SimpleNamespace(
            session_id="S01",
            trader_id="T001",
            trader_slot_id="slot-1",
            stopped_at=datetime(2026, 4, 24, 10, 34, 21),
            ended_reason="",
            last_message="策略停止，原因：测试异常",
            history_record_id="H01",
        )

        QuantApp._trader_desk_handle_stopped_session(app, session)

        self.assertEqual(slot.status, "stopped")
        self.assertEqual(slot.close_reason, "测试异常")
        self.assertEqual(run.status, "stopped")
        self.assertEqual(run.paused_reason, "测试异常")
        self.assertEqual(draft.status, "paused")
        app._ensure_trader_watcher.assert_not_called()
        self.assertEqual(events[0][0], "T001")
        self.assertEqual(events[0][1], "error")
        self.assertIn("watcher 异常结束", events[0][2])

    def test_cleanup_stale_trader_watchers_marks_missing_session_as_stopped(self) -> None:
        run = TraderRunState(trader_id="T001", status="running", armed_session_id="S01")
        slot = TraderSlotRecord(
            slot_id="slot-1",
            trader_id="T001",
            session_id="S01",
            api_name="moni",
            strategy_name="EMA",
            symbol="BTC-USDT-SWAP",
            status="watching",
        )
        events: list[tuple[str, str, str]] = []
        app = SimpleNamespace(
            sessions={},
            _trader_desk_run_by_id=lambda trader_id, create=False: run,
            _trader_desk_slots_for_statuses=lambda trader_id, statuses: [slot] if "watching" in statuses else [],
            _trader_desk_add_event=lambda trader_id, message, level="info": events.append((trader_id, level, message)),
            _save_trader_desk_snapshot=MagicMock(),
        )

        QuantApp._cleanup_stale_trader_watchers(app, "T001")

        self.assertEqual(slot.status, "stopped")
        self.assertEqual(slot.close_reason, "watcher 会话不存在或已停止")
        self.assertEqual(run.armed_session_id, "")
        app._save_trader_desk_snapshot.assert_called_once()
        self.assertEqual(events[0][0], "T001")
        self.assertEqual(events[0][1], "warning")
        self.assertIn("检测到失效 watcher", events[0][2])

    def test_apply_trader_desk_reconciliation_persists_zero_net_pnl_when_missing(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T001",
            template_payload={"strategy_id": "ema_dynamic_long"},
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
            pause_on_stop_loss=True,
        )
        run = TraderRunState(trader_id="T001", status="running", armed_session_id="S01")
        slot = TraderSlotRecord(
            slot_id="slot-1",
            trader_id="T001",
            session_id="S01",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="open",
            quota_occupied=True,
            opened_at=datetime(2026, 4, 24, 15, 0, 0),
            entry_price=Decimal("2312.59"),
            size=Decimal("0.1"),
        )
        events: list[tuple[str, str, str]] = []
        app = SimpleNamespace(
            _trader_desk_slot_for_session=lambda session_id, trader_slot_id="": slot,
            _trader_desk_draft_by_id=lambda trader_id: draft,
            _trader_desk_run_by_id=lambda trader_id, create=False: run,
            _trader_desk_add_event=lambda trader_id, message, level="info": events.append((trader_id, level, message)),
            _save_trader_desk_snapshot=MagicMock(),
            _ensure_trader_watcher=MagicMock(),
        )
        session = SimpleNamespace(
            session_id="S01",
            trader_id="T001",
            trader_slot_id="slot-1",
            ended_reason="OKX止损触发",
            history_record_id="H01",
        )
        ledger_record = SimpleNamespace(
            close_reason="OKX止损触发",
            net_pnl=None,
            opened_at=datetime(2026, 4, 24, 15, 0, 0),
            closed_at=datetime(2026, 4, 24, 15, 6, 0),
            entry_price=Decimal("2312.59"),
            exit_price=Decimal("2311.10"),
            size=Decimal("0.1"),
            history_record_id="H01",
        )

        QuantApp._apply_trader_desk_reconciliation(app, session, ledger_record)

        self.assertEqual(slot.status, "closed_loss")
        self.assertEqual(slot.net_pnl, Decimal("0"))
        self.assertEqual(run.status, "paused_loss")
        self.assertIn("净盈亏=0.00", events[0][2])
        app._ensure_trader_watcher.assert_not_called()

    def test_trader_desk_slot_for_session_prefers_trader_slot_id_over_reused_session_id(self) -> None:
        old_slot = TraderSlotRecord(
            slot_id="slot-old",
            trader_id="T001",
            session_id="S02",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="open",
            created_at=datetime(2026, 4, 26, 12, 7, 21),
        )
        new_slot = TraderSlotRecord(
            slot_id="slot-new",
            trader_id="T001",
            session_id="S02",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="watching",
            created_at=datetime(2026, 4, 27, 8, 5, 56),
        )
        app = SimpleNamespace(_trader_desk_slots=[old_slot, new_slot])

        matched = QuantApp._trader_desk_slot_for_session(app, "S02", "slot-old")

        self.assertIs(matched, old_slot)

    def test_apply_trader_desk_reconciliation_overwrites_slot_open_fields_from_ledger(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T001",
            template_payload={"strategy_id": "ema_dynamic_short"},
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
            pause_on_stop_loss=False,
        )
        run = TraderRunState(trader_id="T001", status="running", armed_session_id="S02")
        slot = TraderSlotRecord(
            slot_id="slot-new",
            trader_id="T001",
            session_id="S02",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="open",
            quota_occupied=True,
            opened_at=datetime(2026, 4, 26, 12, 15, 28),
            entry_price=Decimal("2310.67"),
            size=Decimal("0.1"),
        )
        events: list[tuple[str, str, str]] = []
        app = SimpleNamespace(
            _trader_desk_slot_for_session=lambda session_id, trader_slot_id="": slot,
            _trader_desk_draft_by_id=lambda trader_id: draft,
            _trader_desk_run_by_id=lambda trader_id, create=False: run,
            _trader_desk_add_event=lambda trader_id, message, level="info": events.append((trader_id, level, message)),
            _save_trader_desk_snapshot=MagicMock(),
            _ensure_trader_watcher=MagicMock(),
        )
        session = SimpleNamespace(
            session_id="S02",
            trader_id="T001",
            trader_slot_id="slot-new",
            ended_reason="策略主动平仓",
            history_record_id="H02",
        )
        ledger_record = SimpleNamespace(
            close_reason="策略主动平仓",
            net_pnl=Decimal("-0.27"),
            opened_at=datetime(2026, 4, 27, 8, 37, 57),
            closed_at=datetime(2026, 4, 27, 13, 16, 52),
            entry_price=Decimal("2364.81"),
            exit_price=Decimal("2356.62"),
            size=Decimal("0.1"),
            history_record_id="H02",
        )

        QuantApp._apply_trader_desk_reconciliation(app, session, ledger_record)

        self.assertEqual(slot.opened_at, datetime(2026, 4, 27, 8, 37, 57))
        self.assertEqual(slot.entry_price, Decimal("2364.81"))
        self.assertEqual(slot.exit_price, Decimal("2356.62"))

    def test_repair_trader_desk_slots_from_trade_ledger_rewrites_closed_slot_fields(self) -> None:
        slot = TraderSlotRecord(
            slot_id="slot-1",
            trader_id="T002",
            session_id="S02",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="closed_loss",
            opened_at=datetime(2026, 4, 26, 12, 15, 28),
            closed_at=datetime(2026, 4, 27, 13, 16, 52),
            entry_price=Decimal("2310.67"),
            exit_price=Decimal("2356.62"),
            size=Decimal("0.1"),
            net_pnl=Decimal("-0.27"),
            close_reason="策略主动平仓",
            history_record_id="H02",
        )
        ledger_record = StrategyTradeLedgerRecord(
            record_id="L01",
            history_record_id="H02",
            session_id="S02",
            api_name="moni",
            strategy_id="ema_dynamic_order_short",
            strategy_name="EMA 动态委托做空",
            symbol="ETH-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            environment="demo",
            opened_at=datetime(2026, 4, 27, 8, 37, 57),
            closed_at=datetime(2026, 4, 27, 13, 16, 52),
            entry_price=Decimal("2364.81"),
            exit_price=Decimal("2356.62"),
            size=Decimal("0.1"),
            net_pnl=Decimal("-0.270206047"),
            close_reason="策略主动平仓",
        )
        app = SimpleNamespace(
            _strategy_trade_ledger_records=[ledger_record],
            _trader_desk_slots=[slot],
            _save_trader_desk_snapshot=MagicMock(),
        )

        QuantApp._repair_trader_desk_slots_from_trade_ledger(app)

        self.assertEqual(slot.opened_at, datetime(2026, 4, 27, 8, 37, 57))
        self.assertEqual(slot.entry_price, Decimal("2364.81"))
        self.assertEqual(slot.net_pnl, Decimal("-0.270206047"))
        app._save_trader_desk_snapshot.assert_called_once()

    def test_update_session_counter_from_session_id_uses_max_seen_value(self) -> None:
        app = SimpleNamespace(_session_counter=2)

        QuantApp._update_session_counter_from_session_id(app, "S15")
        QuantApp._update_session_counter_from_session_id(app, "S03")
        QuantApp._update_session_counter_from_session_id(app, "bad-id")

        self.assertEqual(app._session_counter, 15)

    def test_trader_desk_start_slot_skips_when_armed_session_already_exists(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T001",
            template_payload={"strategy_id": "ema_dynamic_short"},
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
        )
        run = TraderRunState(trader_id="T001", status="running", armed_session_id="__starting__")
        app = SimpleNamespace(
            _trader_desk_draft_by_id=lambda trader_id: draft,
            _trader_desk_run_by_id=lambda trader_id, create=False: run,
        )

        started = QuantApp._trader_desk_start_slot(app, "T001")

        self.assertFalse(started)

    def test_delete_trader_desk_draft_cleans_stale_watchers_before_delete(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T001",
            template_payload={"strategy_id": "ema_dynamic_long"},
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
        )
        slot = TraderSlotRecord(
            slot_id="slot-1",
            trader_id="T001",
            session_id="S01",
            api_name="moni",
            strategy_name="EMA",
            symbol="BTC-USDT-SWAP",
            status="watching",
        )

        def _cleanup(_trader_id: str) -> None:
            slot.status = "stopped"

        app = SimpleNamespace(
            _trader_desk_draft_by_id=lambda trader_id: draft,
            _cleanup_stale_trader_watchers=MagicMock(side_effect=_cleanup),
            sessions={},
            _trader_desk_slots_for_statuses=lambda trader_id, statuses: [slot] if slot.status in statuses else [],
            _trader_desk_drafts=[draft],
            _trader_desk_runs=[],
            _trader_desk_slots=[slot],
            _trader_desk_events=[],
            _save_trader_desk_snapshot=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        QuantApp._delete_trader_desk_draft(app, "T001")

        app._cleanup_stale_trader_watchers.assert_called_once_with("T001")
        self.assertEqual(app._trader_desk_drafts, [])

    def test_force_clear_trader_draft_releases_local_slots_and_requests_stop(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T001",
            template_payload={"strategy_id": "ema_dynamic_long"},
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
            status="ready",
        )
        run = TraderRunState(trader_id="T001", status="running", armed_session_id="S01")
        watching_slot = TraderSlotRecord(
            slot_id="slot-1",
            trader_id="T001",
            session_id="S01",
            api_name="moni",
            strategy_name="EMA",
            symbol="BTC-USDT-SWAP",
            status="watching",
        )
        open_slot = TraderSlotRecord(
            slot_id="slot-2",
            trader_id="T001",
            session_id="S02",
            api_name="moni",
            strategy_name="EMA",
            symbol="BTC-USDT-SWAP",
            status="open",
            quota_occupied=True,
            entry_price=Decimal("2300"),
            size=Decimal("0.1"),
        )
        closed_slot = TraderSlotRecord(
            slot_id="slot-3",
            trader_id="T001",
            session_id="S03",
            api_name="moni",
            strategy_name="EMA",
            symbol="BTC-USDT-SWAP",
            status="closed_profit",
            quota_occupied=False,
            closed_at=datetime(2026, 4, 25, 10, 0, 0),
            released_at=datetime(2026, 4, 25, 10, 0, 0),
        )
        events: list[tuple[str, str, str]] = []
        stop_requests: list[str] = []
        app = SimpleNamespace(
            _trader_desk_draft_by_id=lambda trader_id: draft if trader_id == "T001" else None,
            _trader_desk_run_by_id=lambda trader_id, create=False: run if trader_id == "T001" else None,
            _trader_desk_slots=[watching_slot, open_slot, closed_slot],
            sessions={
                "S01": SimpleNamespace(session_id="S01", trader_id="T001", stop_cleanup_in_progress=False, engine=SimpleNamespace(is_running=True)),
                "S02": SimpleNamespace(session_id="S02", trader_id="T001", stop_cleanup_in_progress=False, engine=SimpleNamespace(is_running=False)),
            },
            _request_stop_strategy_session=lambda session_id, **kwargs: stop_requests.append(session_id) or True,
            _trader_desk_add_event=lambda trader_id, message, level="info": events.append((trader_id, level, message)),
            _save_trader_desk_snapshot=MagicMock(),
        )

        QuantApp.force_clear_trader_draft(app, "T001")

        self.assertEqual(draft.status, "paused")
        self.assertEqual(run.status, "paused_manual")
        self.assertEqual(run.paused_reason, "人工强制清格。")
        self.assertEqual(run.armed_session_id, "")
        self.assertEqual(stop_requests, ["S01"])
        self.assertEqual(watching_slot.status, "stopped")
        self.assertEqual(watching_slot.close_reason, "人工强制清格")
        self.assertIsNotNone(watching_slot.released_at)
        self.assertEqual(open_slot.status, "stopped")
        self.assertFalse(open_slot.quota_occupied)
        self.assertEqual(open_slot.close_reason, "人工强制清格（未同步平仓结果）")
        self.assertEqual(closed_slot.status, "closed_profit")
        self.assertEqual(events[0][0], "T001")
        self.assertEqual(events[0][1], "warning")
        self.assertIn("已强制清理 2 个额度格", events[0][2])
        app._save_trader_desk_snapshot.assert_called_once()
        app._save_trader_desk_snapshot.assert_called_once()

    def test_flatten_trader_draft_submits_market_close_orders_and_marks_slots_closed_manual(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T001",
            template_payload={
                "api_name": "moni",
                "symbol": "ETH-USDT-SWAP",
                "config_snapshot": {
                    "inst_id": "ETH-USDT-SWAP",
                    "trade_inst_id": "ETH-USDT-SWAP",
                    "bar": "1m",
                    "ema_period": 21,
                    "atr_period": 10,
                    "atr_stop_multiplier": "1",
                    "atr_take_multiplier": "4",
                    "order_size": "0.1",
                    "trade_mode": "cross",
                    "signal_mode": "short_only",
                    "position_mode": "net",
                    "environment": "demo",
                    "tp_sl_trigger_type": "last",
                },
            },
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
            status="ready",
        )
        run = TraderRunState(trader_id="T001", status="running", armed_session_id="S30")
        watching_slot = TraderSlotRecord(
            slot_id="slot-watch",
            trader_id="T001",
            session_id="S33",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="watching",
        )
        open_slot_one = TraderSlotRecord(
            slot_id="slot-open-1",
            trader_id="T001",
            session_id="S21",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="open",
            quota_occupied=True,
            size=Decimal("0.1"),
            entry_price=Decimal("2300"),
        )
        open_slot_two = TraderSlotRecord(
            slot_id="slot-open-2",
            trader_id="T001",
            session_id="S22",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="open",
            quota_occupied=True,
            size=Decimal("0.1"),
            entry_price=Decimal("2301"),
        )
        slots = [watching_slot, open_slot_one, open_slot_two]
        stop_requests: list[str] = []
        events: list[tuple[str, str, str]] = []

        class _StubClient:
            def __init__(self) -> None:
                self.orders: list[dict[str, object]] = []

            @staticmethod
            def get_instrument(inst_id: str) -> Instrument:
                return Instrument(
                    inst_id=inst_id,
                    inst_type="SWAP",
                    tick_size=Decimal("0.01"),
                    lot_size=Decimal("0.1"),
                    min_size=Decimal("0.1"),
                    state="live",
                )

            @staticmethod
            def get_positions(credentials, *, environment: str):  # noqa: ANN001
                return [
                    OkxPosition(
                        inst_id="ETH-USDT-SWAP",
                        inst_type="SWAP",
                        pos_side="net",
                        mgn_mode="cross",
                        position=Decimal("-0.2"),
                        avail_position=Decimal("-0.2"),
                        avg_price=Decimal("2300"),
                        mark_price=None,
                        unrealized_pnl=None,
                        unrealized_pnl_ratio=None,
                        liquidation_price=None,
                        leverage=None,
                        margin_ccy="USDT",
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

            def place_simple_order(self, credentials, config, *, inst_id: str, side: str, size: Decimal, ord_type: str, pos_side=None, price=None, cl_ord_id=None, reduce_only=None):  # noqa: ANN001,E501
                self.orders.append(
                    {
                        "inst_id": inst_id,
                        "side": side,
                        "size": size,
                        "ord_type": ord_type,
                        "pos_side": pos_side,
                        "cl_ord_id": cl_ord_id,
                    }
                )
                return OkxOrderResult(
                    ord_id=f"ord-{len(self.orders)}",
                    cl_ord_id=str(cl_ord_id or ""),
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                )

            @staticmethod
            def get_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                return OkxOrderStatus(
                    ord_id=str(ord_id or "ord-1"),
                    state="filled",
                    side="buy",
                    ord_type="market",
                    price=Decimal("2299.5"),
                    avg_price=Decimal("2299.5"),
                    size=Decimal("0.1"),
                    filled_size=Decimal("0.1"),
                    raw={},
                )

        client = _StubClient()
        app = SimpleNamespace(
            client=client,
            _trader_desk_draft_by_id=lambda trader_id: draft if trader_id == "T001" else None,
            _trader_desk_run_by_id=lambda trader_id, create=False: run if trader_id == "T001" else None,
            _trader_desk_slots_for_statuses=lambda trader_id, statuses: [slot for slot in slots if slot.status in statuses],
            _request_stop_strategy_session=lambda session_id, **kwargs: stop_requests.append(session_id) or True,
            _trader_desk_add_event=lambda trader_id, message, level="info": events.append((trader_id, level, message)),
            _save_trader_desk_snapshot=MagicMock(),
            _credentials_for_profile_or_none=lambda profile_name: SimpleNamespace(profile_name=profile_name),
            _submit_trader_manual_flatten_orders=lambda draft_record, open_slot_records, now, flatten_mode="market": QuantApp._submit_trader_manual_flatten_orders(
                app,
                draft_record,
                open_slot_records,
                now,
                flatten_mode=flatten_mode,
            ),
            _lookup_trader_manual_flatten_order_status=lambda credentials, config, inst_id, result: QuantApp._lookup_trader_manual_flatten_order_status(
                app,
                credentials,
                config,
                inst_id=inst_id,
                result=result,
            ),
            _build_trader_manual_flatten_cl_ord_id=QuantApp._build_trader_manual_flatten_cl_ord_id,
            _trader_manual_flatten_open_side=QuantApp._trader_manual_flatten_open_side,
            _trader_position_closeable_size=QuantApp._trader_position_closeable_size,
            _trader_slot_flatten_size=QuantApp._trader_slot_flatten_size,
            _normalize_trader_manual_flatten_mode=QuantApp._normalize_trader_manual_flatten_mode,
            _trader_manual_flatten_mode_label=QuantApp._trader_manual_flatten_mode_label,
            _resolve_trader_best_quote_flatten_price=lambda instrument, side: QuantApp._resolve_trader_best_quote_flatten_price(
                app,
                instrument,
                side=side,
            ),
            _clear_trader_manual_flatten_pending=QuantApp._clear_trader_manual_flatten_pending,
            _mark_trader_slot_manual_flatten_closed=lambda slot, now, exit_price, flatten_mode: QuantApp._mark_trader_slot_manual_flatten_closed(
                app,
                slot,
                now=now,
                exit_price=exit_price,
                flatten_mode=flatten_mode,
            ),
        )

        QuantApp.flatten_trader_draft(app, "T001")

        self.assertEqual(draft.status, "paused")
        self.assertEqual(run.status, "paused_manual")
        self.assertEqual(run.armed_session_id, "")
        self.assertEqual(stop_requests, ["S21", "S22", "S33"])
        self.assertEqual(watching_slot.status, "stopped")
        self.assertEqual(open_slot_one.status, "closed_manual")
        self.assertEqual(open_slot_two.status, "closed_manual")
        self.assertFalse(open_slot_one.quota_occupied)
        self.assertFalse(open_slot_two.quota_occupied)
        self.assertEqual(open_slot_one.close_reason, "人工手动平仓")
        self.assertEqual(open_slot_two.close_reason, "人工手动平仓")
        self.assertEqual(open_slot_one.exit_price, Decimal("2299.5"))
        self.assertEqual(len(client.orders), 2)
        self.assertEqual(client.orders[0]["side"], "buy")
        self.assertEqual(client.orders[1]["side"], "buy")
        self.assertTrue(any("手动平仓结果" in event[2] for event in events))
        app._save_trader_desk_snapshot.assert_called_once()

    def test_submit_trader_manual_flatten_orders_best_quote_keeps_slot_open_until_filled(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T001",
            template_payload={
                "api_name": "moni",
                "symbol": "ETH-USDT-SWAP",
                "config_snapshot": {
                    "inst_id": "ETH-USDT-SWAP",
                    "trade_inst_id": "ETH-USDT-SWAP",
                    "bar": "1m",
                    "ema_period": 21,
                    "atr_period": 10,
                    "atr_stop_multiplier": "1",
                    "atr_take_multiplier": "4",
                    "order_size": "0.1",
                    "trade_mode": "cross",
                    "signal_mode": "short_only",
                    "position_mode": "net",
                    "environment": "demo",
                    "tp_sl_trigger_type": "last",
                },
            },
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
            status="ready",
        )
        slot = TraderSlotRecord(
            slot_id="slot-open-1",
            trader_id="T001",
            session_id="S21",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="open",
            quota_occupied=True,
            size=Decimal("0.1"),
            entry_price=Decimal("2300"),
        )
        events: list[tuple[str, str, str]] = []

        class _StubClient:
            def __init__(self) -> None:
                self.orders: list[dict[str, object]] = []

            @staticmethod
            def get_instrument(inst_id: str) -> Instrument:
                return Instrument(
                    inst_id=inst_id,
                    inst_type="SWAP",
                    tick_size=Decimal("0.01"),
                    lot_size=Decimal("0.1"),
                    min_size=Decimal("0.1"),
                    state="live",
                )

            @staticmethod
            def get_positions(credentials, *, environment: str):  # noqa: ANN001
                return [
                    OkxPosition(
                        inst_id="ETH-USDT-SWAP",
                        inst_type="SWAP",
                        pos_side="net",
                        mgn_mode="cross",
                        position=Decimal("-0.1"),
                        avail_position=Decimal("-0.1"),
                        avg_price=Decimal("2300"),
                        mark_price=None,
                        unrealized_pnl=None,
                        unrealized_pnl_ratio=None,
                        liquidation_price=None,
                        leverage=None,
                        margin_ccy="USDT",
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

            @staticmethod
            def get_order_book(inst_id: str, depth: int = 5):  # noqa: ANN001
                return SimpleNamespace(
                    inst_id=inst_id,
                    bids=((Decimal("2299.10"), Decimal("5")),),
                    asks=((Decimal("2299.20"), Decimal("5")),),
                    raw={},
                )

            @staticmethod
            def get_ticker(inst_id: str):  # noqa: ANN001
                return SimpleNamespace(inst_id=inst_id, bid=Decimal("2299.10"), ask=Decimal("2299.20"))

            def place_simple_order(self, credentials, config, *, inst_id: str, side: str, size: Decimal, ord_type: str, pos_side=None, price=None, cl_ord_id=None, reduce_only=None):  # noqa: ANN001,E501
                self.orders.append(
                    {
                        "inst_id": inst_id,
                        "side": side,
                        "size": size,
                        "ord_type": ord_type,
                        "price": price,
                        "pos_side": pos_side,
                        "cl_ord_id": cl_ord_id,
                    }
                )
                return OkxOrderResult(
                    ord_id="ord-1",
                    cl_ord_id=str(cl_ord_id or ""),
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                )

            @staticmethod
            def get_order(credentials, config, *, inst_id: str, ord_id=None, cl_ord_id=None):  # noqa: ANN001
                return OkxOrderStatus(
                    ord_id=str(ord_id or "ord-1"),
                    state="live",
                    side="buy",
                    ord_type="limit",
                    price=Decimal("2299.10"),
                    avg_price=None,
                    size=Decimal("0.1"),
                    filled_size=Decimal("0"),
                    raw={},
                )

        client = _StubClient()
        app = SimpleNamespace(
            client=client,
            _credentials_for_profile_or_none=lambda profile_name: SimpleNamespace(profile_name=profile_name),
            _trader_desk_add_event=lambda trader_id, message, level="info": events.append((trader_id, level, message)),
            _trader_manual_flatten_open_side=QuantApp._trader_manual_flatten_open_side,
            _trader_position_closeable_size=QuantApp._trader_position_closeable_size,
            _trader_slot_flatten_size=QuantApp._trader_slot_flatten_size,
            _build_trader_manual_flatten_cl_ord_id=QuantApp._build_trader_manual_flatten_cl_ord_id,
            _lookup_trader_manual_flatten_order_status=lambda credentials, config, inst_id, result: QuantApp._lookup_trader_manual_flatten_order_status(
                app,
                credentials,
                config,
                inst_id=inst_id,
                result=result,
            ),
            _normalize_trader_manual_flatten_mode=QuantApp._normalize_trader_manual_flatten_mode,
            _trader_manual_flatten_mode_label=QuantApp._trader_manual_flatten_mode_label,
            _resolve_trader_best_quote_flatten_price=lambda instrument, side: QuantApp._resolve_trader_best_quote_flatten_price(
                app,
                instrument,
                side=side,
            ),
            _clear_trader_manual_flatten_pending=QuantApp._clear_trader_manual_flatten_pending,
            _mark_trader_slot_manual_flatten_closed=lambda opened_slot, now, exit_price, flatten_mode: QuantApp._mark_trader_slot_manual_flatten_closed(
                app,
                opened_slot,
                now=now,
                exit_price=exit_price,
                flatten_mode=flatten_mode,
            ),
        )

        submitted_count, stale_count, failed_count = QuantApp._submit_trader_manual_flatten_orders(
            app,
            draft,
            [slot],
            datetime(2026, 4, 28, 11, 0, 0),
            flatten_mode="best_quote",
        )

        self.assertEqual((submitted_count, stale_count, failed_count), (1, 0, 0))
        self.assertEqual(slot.status, "open")
        self.assertTrue(slot.quota_occupied)
        self.assertEqual(slot.pending_manual_exit_mode, "best_quote")
        self.assertEqual(slot.pending_manual_exit_inst_id, "ETH-USDT-SWAP")
        self.assertEqual(slot.pending_manual_exit_order_id, "ord-1")
        self.assertEqual(client.orders[0]["ord_type"], "limit")
        self.assertEqual(client.orders[0]["price"], Decimal("2299.10"))
        self.assertIn("挂单价=2299.1", slot.note)
        self.assertTrue(any("待成交" in event[2] for event in events))

    def test_refresh_trader_pending_manual_flatten_orders_marks_filled_slot_closed_manual(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T001",
            template_payload={
                "api_name": "moni",
                "symbol": "ETH-USDT-SWAP",
                "config_snapshot": {
                    "inst_id": "ETH-USDT-SWAP",
                    "trade_inst_id": "ETH-USDT-SWAP",
                    "bar": "1m",
                    "ema_period": 21,
                    "atr_period": 10,
                    "atr_stop_multiplier": "1",
                    "atr_take_multiplier": "4",
                    "order_size": "0.1",
                    "trade_mode": "cross",
                    "signal_mode": "short_only",
                    "position_mode": "net",
                    "environment": "demo",
                    "tp_sl_trigger_type": "last",
                },
            },
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
            status="paused",
        )
        slot = TraderSlotRecord(
            slot_id="slot-open-1",
            trader_id="T001",
            session_id="S21",
            api_name="moni",
            strategy_name="EMA",
            symbol="ETH-USDT-SWAP",
            status="open",
            quota_occupied=True,
            size=Decimal("0.1"),
            entry_price=Decimal("2300"),
            pending_manual_exit_mode="best_quote",
            pending_manual_exit_inst_id="ETH-USDT-SWAP",
            pending_manual_exit_order_id="ord-1",
            pending_manual_exit_cl_ord_id="cl-1",
        )
        events: list[tuple[str, str, str]] = []

        app = SimpleNamespace(
            _trader_desk_slots=[slot],
            client=SimpleNamespace(
                get_order=lambda credentials, config, *, inst_id, ord_id=None, cl_ord_id=None: OkxOrderStatus(
                    ord_id=str(ord_id or "ord-1"),
                    state="filled",
                    side="buy",
                    ord_type="limit",
                    price=Decimal("2299.10"),
                    avg_price=Decimal("2299.08"),
                    size=Decimal("0.1"),
                    filled_size=Decimal("0.1"),
                    raw={},
                )
            ),
            _trader_desk_draft_by_id=lambda trader_id: draft if trader_id == "T001" else None,
            _credentials_for_profile_or_none=lambda profile_name: SimpleNamespace(profile_name=profile_name),
            _trader_desk_add_event=lambda trader_id, message, level="info": events.append((trader_id, level, message)),
            _save_trader_desk_snapshot=MagicMock(),
            _mark_trader_slot_manual_flatten_closed=lambda opened_slot, now, exit_price, flatten_mode: QuantApp._mark_trader_slot_manual_flatten_closed(
                app,
                opened_slot,
                now=now,
                exit_price=exit_price,
                flatten_mode=flatten_mode,
            ),
            _normalize_trader_manual_flatten_mode=QuantApp._normalize_trader_manual_flatten_mode,
            _trader_manual_flatten_mode_label=QuantApp._trader_manual_flatten_mode_label,
            _clear_trader_manual_flatten_pending=QuantApp._clear_trader_manual_flatten_pending,
        )

        QuantApp._refresh_trader_pending_manual_flatten_orders(app, "T001")

        self.assertEqual(slot.status, "closed_manual")
        self.assertFalse(slot.quota_occupied)
        self.assertEqual(slot.exit_price, Decimal("2299.08"))
        self.assertEqual(slot.pending_manual_exit_order_id, "")
        self.assertTrue(any("人工平仓单已成交" in event[2] for event in events))
        app._save_trader_desk_snapshot.assert_called_once()

    def test_submit_selected_position_manual_flatten_best_quote_uses_ask1_for_long_position(self) -> None:
        position = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="net",
            mgn_mode="cross",
            position=Decimal("0.3"),
            avail_position=Decimal("0.2"),
            avg_price=Decimal("2300"),
            mark_price=None,
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy="USDT",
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

        class _StubClient:
            def __init__(self) -> None:
                self.orders: list[dict[str, object]] = []

            @staticmethod
            def get_instrument(inst_id: str) -> Instrument:
                return Instrument(
                    inst_id=inst_id,
                    inst_type="SWAP",
                    tick_size=Decimal("0.01"),
                    lot_size=Decimal("0.1"),
                    min_size=Decimal("0.1"),
                    state="live",
                )

            @staticmethod
            def get_order_book(inst_id: str, depth: int = 5):  # noqa: ANN001
                return SimpleNamespace(
                    inst_id=inst_id,
                    bids=((Decimal("2299.10"), Decimal("5")),),
                    asks=((Decimal("2299.20"), Decimal("5")),),
                    raw={},
                )

            @staticmethod
            def get_ticker(inst_id: str):  # noqa: ANN001
                return SimpleNamespace(inst_id=inst_id, bid=Decimal("2299.10"), ask=Decimal("2299.20"))

            def place_simple_order(self, credentials, config, *, inst_id: str, side: str, size: Decimal, ord_type: str, pos_side=None, price=None, cl_ord_id=None, reduce_only=None):  # noqa: ANN001,E501
                self.orders.append(
                    {
                        "inst_id": inst_id,
                        "side": side,
                        "size": size,
                        "ord_type": ord_type,
                        "pos_side": pos_side,
                        "price": price,
                        "cl_ord_id": cl_ord_id,
                    }
                )
                return OkxOrderResult(
                    ord_id="ord-position-1",
                    cl_ord_id=str(cl_ord_id or ""),
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                )

        client = _StubClient()
        app = SimpleNamespace(
            client=client,
            _positions_context_profile_name="apiA",
            _positions_effective_environment="demo",
            environment_label=_Var("模拟盘"),
            trade_mode_label=_Var("全仓"),
            _credentials_for_profile_or_none=lambda profile_name: SimpleNamespace(profile_name=profile_name),
            _normalize_position_manual_flatten_mode=QuantApp._normalize_position_manual_flatten_mode,
            _build_selected_position_manual_flatten_config=lambda selected: QuantApp._build_selected_position_manual_flatten_config(
                app,
                selected,
            ),
            _selected_position_close_size=lambda selected: QuantApp._selected_position_close_size(app, selected),
            _resolve_trader_best_quote_flatten_price=lambda instrument, side: QuantApp._resolve_trader_best_quote_flatten_price(
                app,
                instrument,
                side=side,
            ),
        )

        result, price, normalized_mode = QuantApp._submit_selected_position_manual_flatten(
            app,
            position,
            "best_quote",
        )

        self.assertEqual(result.ord_id, "ord-position-1")
        self.assertEqual(price, Decimal("2299.20"))
        self.assertEqual(normalized_mode, "best_quote")
        self.assertEqual(client.orders[0]["side"], "sell")
        self.assertEqual(client.orders[0]["ord_type"], "limit")
        self.assertEqual(client.orders[0]["price"], Decimal("2299.20"))
        self.assertEqual(client.orders[0]["size"], Decimal("0.2"))



    def test_flatten_selected_position_best_quote_starts_async_submit(self) -> None:
        position = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="net",
            mgn_mode="cross",
            position=Decimal("-0.1"),
            avail_position=Decimal("-0.1"),
            avg_price=Decimal("2300"),
            mark_price=None,
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy="USDT",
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
        client = SimpleNamespace(
            get_instrument=lambda inst_id: Instrument(
                inst_id=inst_id,
                inst_type="SWAP",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.1"),
                min_size=Decimal("0.1"),
                state="live",
            )
        )

        app = SimpleNamespace(
            _selected_position_item=lambda: position,
            client=client,
            _position_action_parent=lambda: "parent-window",
            _positions_context_profile_name=None,
            _current_credential_profile=lambda: "test-profile",
            _credentials_for_profile_or_none=lambda profile_name: SimpleNamespace(profile_name=profile_name),
            _normalize_position_manual_flatten_mode=QuantApp._normalize_position_manual_flatten_mode,
            _position_manual_flatten_mode_label=QuantApp._position_manual_flatten_mode_label,
            _positions_effective_environment="demo",
            environment_label=_Var("???"),
            _selected_position_close_size=lambda selected: QuantApp._selected_position_close_size(app, selected),
            _build_selected_position_manual_flatten_config=lambda selected: QuantApp._build_selected_position_manual_flatten_config(app, selected),
            _start_selected_position_manual_flatten=MagicMock(),
            _enqueue_log=MagicMock(),
            refresh_positions=MagicMock(),
            refresh_pending_orders=MagicMock(),
        )

        with patch("okx_quant.ui.messagebox.askyesnocancel", return_value=False) as askyesnocancel, patch(
            "okx_quant.ui.messagebox.showinfo"
        ) as showinfo:
            QuantApp.flatten_selected_position(app)

        askyesnocancel.assert_called_once()
        showinfo.assert_not_called()
        app._start_selected_position_manual_flatten.assert_called_once()
        _, start_kwargs = app._start_selected_position_manual_flatten.call_args
        self.assertTrue(start_kwargs["direction_label"])
        self.assertIn("BUY", start_kwargs["close_side_label"])
        self.assertEqual(start_kwargs["submit_size_text"], "0.1")
        self.assertEqual(start_kwargs["parent"], "parent-window")
        app.refresh_positions.assert_not_called()
        app.refresh_pending_orders.assert_not_called()

    def test_finish_selected_position_manual_flatten_success_schedules_light_refresh(self) -> None:
        position = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="net",
            mgn_mode="cross",
            position=Decimal("-0.1"),
            avail_position=Decimal("-0.1"),
            avg_price=Decimal("2300"),
            mark_price=None,
            unrealized_pnl=None,
            unrealized_pnl_ratio=None,
            liquidation_price=None,
            leverage=None,
            margin_ccy="USDT",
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
        root = _AfterRoot()
        app = SimpleNamespace(
            root=root,
            _positions_context_profile_name=None,
            _current_credential_profile=lambda: "test-profile",
            _normalize_position_manual_flatten_mode=QuantApp._normalize_position_manual_flatten_mode,
            _position_manual_flatten_mode_label=QuantApp._position_manual_flatten_mode_label,
            _schedule_selected_position_manual_flatten_follow_up_refresh=lambda flatten_mode: QuantApp._schedule_selected_position_manual_flatten_follow_up_refresh(
                app
                ,
                flatten_mode,
            ),
            _selected_position_manual_flatten_after=lambda delay_ms, callback: QuantApp._selected_position_manual_flatten_after(
                app,
                delay_ms,
                callback,
            ),
            _enqueue_log=MagicMock(),
            refresh_positions=MagicMock(),
            refresh_pending_orders=MagicMock(),
            _selected_position_manual_flatten_running=True,
        )

        with patch("okx_quant.ui.messagebox.showinfo") as showinfo:
            QuantApp._finish_selected_position_manual_flatten_success(
                app,
                position=position,
                result=OkxOrderResult(
                    ord_id="ord-position-2",
                    cl_ord_id="cl-position-2",
                    s_code="0",
                    s_msg="accepted",
                    raw={},
                ),
                price=Decimal("2299.10"),
                normalized_flatten_mode="best_quote",
                direction_label="绌哄ご",
                close_side_label="BUY 涔板叆骞充粨",
                submit_size_text="0.1",
                parent="parent-window",
            )

        showinfo.assert_called_once()
        self.assertFalse(app._selected_position_manual_flatten_running)
        app._enqueue_log.assert_called_once()
        self.assertEqual([delay for delay, _ in root.calls], [450, 1800])
        for _, callback in root.calls:
            callback()
        app.refresh_positions.assert_called_once()
        app.refresh_pending_orders.assert_called_once()

    def test_build_strategy_trade_reconciliation_result_attributes_stop_loss_and_net_pnl(self) -> None:
        session = self._make_session()
        trade = StrategyTradeRuntimeState(
            round_id="round-1",
            signal_bar_at=datetime(2026, 4, 23, 8, 0, 0),
            opened_logged_at=datetime(2026, 4, 23, 8, 15, 13),
            entry_order_id="1001",
            entry_client_order_id="s01emaent042300000897343",
            entry_price=Decimal("2358.42"),
            size=Decimal("0.1"),
            protective_algo_cl_ord_id="s01emaslg042300000897344",
            current_stop_price=Decimal("2320.66"),
            reconciliation_started=True,
        )
        prefix = _session_order_prefixes(session)[0]
        open_ms = int(datetime(2026, 4, 23, 8, 15, 13).timestamp() * 1000)
        close_ms = int(datetime(2026, 4, 23, 17, 9, 20).timestamp() * 1000)
        snapshot = StrategyTradeReconciliationSnapshot(
            effective_environment="demo",
            order_history=[
                SimpleNamespace(
                    client_order_id=f"{prefix}ent042300000897343",
                    algo_client_order_id="",
                    order_id="1001",
                    algo_id="",
                    inst_id="ETH-USDT-SWAP",
                    side="buy",
                    pos_side="long",
                    filled_size=Decimal("0.1"),
                    actual_size=Decimal("0.1"),
                    avg_price=Decimal("2358.42"),
                    actual_price=Decimal("2358.42"),
                    price=Decimal("2358.42"),
                    fee=Decimal("-0.04"),
                    pnl=None,
                    state="filled",
                    update_time=open_ms,
                    created_time=open_ms,
                ),
                SimpleNamespace(
                    client_order_id="",
                    algo_client_order_id=f"{prefix}slg042300000897344",
                    order_id="2001",
                    algo_id="3001",
                    inst_id="ETH-USDT-SWAP",
                    side="sell",
                    pos_side="long",
                    filled_size=Decimal("0.1"),
                    actual_size=Decimal("0.1"),
                    avg_price=Decimal("2320.66"),
                    actual_price=Decimal("2320.66"),
                    price=Decimal("2320.66"),
                    fee=Decimal("-0.04"),
                    pnl=Decimal("-3.78"),
                    state="filled",
                    update_time=close_ms,
                    created_time=close_ms,
                ),
            ],
            fills=[
                SimpleNamespace(
                    inst_id="ETH-USDT-SWAP",
                    order_id="1001",
                    fill_time=open_ms,
                    fill_price=Decimal("2358.42"),
                    fill_size=Decimal("0.1"),
                    fill_fee=Decimal("-0.04"),
                    pnl=None,
                ),
                SimpleNamespace(
                    inst_id="ETH-USDT-SWAP",
                    order_id="2001",
                    fill_time=close_ms,
                    fill_price=Decimal("2320.66"),
                    fill_size=Decimal("0.1"),
                    fill_fee=Decimal("-0.04"),
                    pnl=Decimal("-3.78"),
                ),
            ],
            position_history=[
                SimpleNamespace(
                    inst_id="ETH-USDT-SWAP",
                    update_time=close_ms,
                    close_avg_price=Decimal("2320.66"),
                    pnl=Decimal("-3.78"),
                    realized_pnl=Decimal("-3.87"),
                )
            ],
            account_bills=[
                SimpleNamespace(
                    inst_id="ETH-USDT-SWAP",
                    bill_time=close_ms,
                    bill_sub_type="173",
                    bill_type="8",
                    business_type="",
                    event_type="",
                    amount=Decimal("-0.01"),
                    pnl=Decimal("-0.01"),
                    balance_change=Decimal("-0.01"),
                )
            ],
        )
        app = SimpleNamespace(
            _next_strategy_trade_ledger_record_id=lambda session_, round_id, closed_at: "T01",
            _is_funding_fee_bill=QuantApp._is_funding_fee_bill,
        )

        result = QuantApp._build_strategy_trade_reconciliation_result(app, session, trade, snapshot)

        self.assertEqual(result.ledger_record.record_id, "T01")
        self.assertEqual(result.ledger_record.round_id, "round-1")
        self.assertEqual(result.ledger_record.close_reason, "OKX止损触发")
        self.assertEqual(result.ledger_record.gross_pnl, Decimal("-3.78"))
        self.assertEqual(result.ledger_record.net_pnl, Decimal("-3.87"))
        self.assertIn("本轮结束", result.attribution_summary)
        self.assertIn("roundId=round-1", result.attribution_summary)
        self.assertIn("原开仓ordId=1001", result.attribution_summary)
        self.assertIn("clOrdId=s01emaent042300000897343", result.attribution_summary)
        self.assertIn("本轮结束 |", result.attribution_summary)
        self.assertIn("原因=OKX止损触发", result.attribution_summary)
        self.assertIn("累计净盈亏=-3.87", result.cumulative_summary)

    def test_build_strategy_trade_reconciliation_result_prefers_local_close_match_for_same_symbol_history(self) -> None:
        session = self._make_session()
        session.strategy_id = "ema55_slope_short"
        session.strategy_name = "均线斜率做空"
        session.symbol = "DOGE-USDT-SWAP"
        session.direction_label = "只做空"
        session.config = SimpleNamespace(
            trade_inst_id="DOGE-USDT-SWAP",
            inst_id="DOGE-USDT-SWAP",
            environment="demo",
            run_mode="trade",
            tp_sl_mode="local_trade",
            take_profit_mode="dynamic",
            position_mode="long_short",
            signal_mode="short_only",
            strategy_id="ema55_slope_short",
        )
        trade = StrategyTradeRuntimeState(
            round_id="round-s21",
            signal_bar_at=datetime(2026, 6, 22, 8, 0, 0),
            opened_logged_at=datetime(2026, 6, 22, 8, 0, 19),
            closed_logged_at=datetime(2026, 6, 22, 9, 2, 12),
            entry_order_id="366-entry",
            exit_order_id="366-exit",
            entry_price=Decimal("0.08219"),
            exit_price=Decimal("0.08320"),
            size=Decimal("6.06"),
            exit_size=Decimal("6.06"),
            close_reason_hint="本地止损触发",
            current_stop_price=Decimal("0.08318"),
            reconciliation_started=True,
        )
        open_ms = int(datetime(2026, 6, 22, 8, 0, 19).timestamp() * 1000)
        close_ms = int(datetime(2026, 6, 22, 9, 2, 12).timestamp() * 1000)
        later_ms = int(datetime(2026, 6, 22, 9, 8, 0).timestamp() * 1000)
        snapshot = StrategyTradeReconciliationSnapshot(
            effective_environment="demo",
            order_history=[
                SimpleNamespace(
                    client_order_id="",
                    algo_client_order_id="",
                    order_id="366-entry",
                    algo_id="",
                    inst_id="DOGE-USDT-SWAP",
                    side="sell",
                    pos_side="short",
                    filled_size=Decimal("6.06"),
                    actual_size=Decimal("6.06"),
                    avg_price=Decimal("0.08219"),
                    actual_price=Decimal("0.08219"),
                    price=Decimal("0.08219"),
                    fee=Decimal("-0.09"),
                    pnl=None,
                    state="filled",
                    update_time=open_ms,
                    created_time=open_ms,
                ),
                SimpleNamespace(
                    client_order_id="",
                    algo_client_order_id="",
                    order_id="366-exit",
                    algo_id="",
                    inst_id="DOGE-USDT-SWAP",
                    side="buy",
                    pos_side="short",
                    filled_size=Decimal("6.06"),
                    actual_size=Decimal("6.06"),
                    avg_price=Decimal("0.08320"),
                    actual_price=Decimal("0.08320"),
                    price=Decimal("0.08320"),
                    fee=Decimal("-0.36"),
                    pnl=Decimal("-4.3215"),
                    state="filled",
                    update_time=close_ms,
                    created_time=close_ms,
                ),
            ],
            fills=[
                SimpleNamespace(
                    inst_id="DOGE-USDT-SWAP",
                    order_id="366-entry",
                    fill_time=open_ms,
                    fill_price=Decimal("0.08219"),
                    fill_size=Decimal("6.06"),
                    fill_fee=Decimal("-0.09"),
                    pnl=None,
                ),
                SimpleNamespace(
                    inst_id="DOGE-USDT-SWAP",
                    order_id="366-exit",
                    fill_time=close_ms,
                    fill_price=Decimal("0.08320"),
                    fill_size=Decimal("6.06"),
                    fill_fee=Decimal("-0.36"),
                    pnl=Decimal("-4.3215"),
                ),
            ],
            position_history=[
                SimpleNamespace(
                    inst_id="DOGE-USDT-SWAP",
                    pos_side="short",
                    close_size=Decimal("6.06"),
                    open_avg_price=Decimal("0.08219"),
                    close_avg_price=Decimal("0.08320"),
                    update_time=close_ms,
                    pnl=Decimal("-4.3215"),
                    realized_pnl=Decimal("-4.8625768769212535"),
                    fee=Decimal("-0.36"),
                    funding_fee=Decimal("-0.0901668329212535"),
                ),
                SimpleNamespace(
                    inst_id="DOGE-USDT-SWAP",
                    pos_side="short",
                    close_size=Decimal("6.06"),
                    open_avg_price=Decimal("0.08100"),
                    close_avg_price=Decimal("0.08450"),
                    update_time=later_ms,
                    pnl=Decimal("-6.12"),
                    realized_pnl=Decimal("-6.48"),
                    fee=Decimal("-0.36"),
                    funding_fee=Decimal("0"),
                ),
            ],
            account_bills=[],
        )
        app = SimpleNamespace(
            _next_strategy_trade_ledger_record_id=lambda session_, round_id, closed_at: "TS21",
            _is_funding_fee_bill=QuantApp._is_funding_fee_bill,
            _position_instruments={},
            _match_strategy_trade_position_history=lambda items, **kwargs: QuantApp._match_strategy_trade_position_history(
                items,
                **kwargs,
            ),
        )

        result = QuantApp._build_strategy_trade_reconciliation_result(app, session, trade, snapshot)

        self.assertEqual(result.ledger_record.close_reason, "本地止损触发")
        self.assertEqual(result.ledger_record.exit_order_id, "366-exit")
        self.assertEqual(result.ledger_record.gross_pnl, Decimal("-4.3215"))
        self.assertEqual(result.ledger_record.net_pnl, Decimal("-4.8625768769212535"))
        self.assertEqual(result.ledger_record.funding_fee, Decimal("-0.0901668329212535"))
        self.assertIn("原因=本地止损触发", result.attribution_summary)
        self.assertIn("净盈亏=-4.86", result.attribution_summary)

    def test_build_strategy_trade_reconciliation_result_uses_exact_manual_close_order_without_strategy_id(self) -> None:
        session = self._make_session()
        trade = StrategyTradeRuntimeState(
            round_id="round-manual-1",
            opened_logged_at=datetime(2026, 9, 10, 3, 0, 32),
            entry_order_id="ENTRY-1",
            exit_order_id="MANUAL-EXIT-1",
            entry_price=Decimal("2358.42"),
            size=Decimal("0.1"),
            manual_reason="manual_flatten",
            close_reason_hint="人工提前平仓",
            reconciliation_started=True,
        )
        close_ms = int(datetime(2026, 9, 10, 11, 0, 20).timestamp() * 1000)
        snapshot = StrategyTradeReconciliationSnapshot(
            effective_environment="demo",
            order_history=[
                SimpleNamespace(
                    # Manual close orders are deliberately not assigned the
                    # strategy's clOrdId prefix.
                    client_order_id="",
                    algo_client_order_id="",
                    order_id="MANUAL-EXIT-1",
                    algo_id="",
                    inst_id="ETH-USDT-SWAP",
                    side="sell",
                    pos_side="long",
                    filled_size=Decimal("0.1"),
                    actual_size=Decimal("0.1"),
                    avg_price=Decimal("2340.00"),
                    actual_price=Decimal("2340.00"),
                    price=Decimal("2340.00"),
                    fee=Decimal("-0.04"),
                    pnl=Decimal("-1.842"),
                    state="filled",
                    update_time=close_ms,
                    created_time=close_ms,
                )
            ],
            fills=[],
            position_history=[],
            account_bills=[],
        )
        app = SimpleNamespace(
            _next_strategy_trade_ledger_record_id=lambda session_, round_id, closed_at: "TM01",
            _is_funding_fee_bill=QuantApp._is_funding_fee_bill,
            _position_instruments={},
        )

        result = QuantApp._build_strategy_trade_reconciliation_result(app, session, trade, snapshot)

        self.assertEqual(result.ledger_record.close_reason, "人工提前平仓")
        self.assertEqual(result.ledger_record.exit_order_id, "MANUAL-EXIT-1")
        self.assertEqual(result.ledger_record.exit_price, Decimal("2340.00"))
        self.assertEqual(result.ledger_record.gross_pnl, Decimal("-1.842"))
        self.assertEqual(result.ledger_record.net_pnl, Decimal("-1.882"))

    def test_manual_close_reconciliation_queries_exact_order_only_when_bounded_history_misses_it(self) -> None:
        session = self._make_session()
        session.config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            trade_inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="live",
            tp_sl_trigger_type="mark",
        )
        trade = StrategyTradeRuntimeState(
            round_id="round-manual-query-1",
            exit_order_id="MANUAL-EXIT-2",
            manual_reason="manual_flatten",
            close_reason_hint="人工提前平仓",
        )
        snapshot = StrategyTradeReconciliationSnapshot(
            effective_environment="live",
            order_history=[],
            fills=[],
            position_history=[],
            account_bills=[],
        )
        status = SimpleNamespace(
            ord_id="MANUAL-EXIT-2",
            state="filled",
            side="sell",
            price=Decimal("2340"),
            avg_price=Decimal("2339.5"),
            size=Decimal("0.1"),
            filled_size=Decimal("0.1"),
            raw={"posSide": "long", "fee": "-0.04", "pnl": "-1.892", "uTime": "1789018832000", "cTime": "1789018831000"},
        )
        app = SimpleNamespace(client=MagicMock())
        app.client.get_order.return_value = status

        requested = QuantApp._append_confirmed_manual_close_to_reconciliation_snapshot(
            app,
            session,
            trade,
            SimpleNamespace(),
            snapshot,
        )

        self.assertTrue(requested)
        app.client.get_order.assert_called_once()
        self.assertEqual(len(snapshot.order_history), 1)
        self.assertEqual(snapshot.order_history[0].order_id, "MANUAL-EXIT-2")
        self.assertEqual(snapshot.order_history[0].avg_price, Decimal("2339.5"))
        self.assertIn("定向确认 OKX 成交", snapshot.environment_note)

    def test_historical_manual_close_repair_queries_archived_session_and_backfills(self) -> None:
        history = SimpleNamespace(
            record_id="H240",
            session_id="S240",
            api_name="ReapAi",
            strategy_id="ema55_slope_short",
            strategy_name="均线斜率做空",
            symbol="DOGE-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            started_at=datetime(2026, 9, 10, 3, 0, 0),
            log_file_path="D:/logs/S240.log",
            config_snapshot={},
        )
        round_info = SimpleNamespace(close_reason="人工平仓", exit_order_id="EXIT-240", symbol="DOGE-USDT-SWAP")
        config = SimpleNamespace(environment="live")
        status = SimpleNamespace(
            ord_id="EXIT-240",
            state="filled",
            side="buy",
            ord_type="market",
            price=None,
            size=Decimal("3.17"),
            filled_size=Decimal("3.17"),
            avg_price=Decimal("0.08599"),
            raw={"uTime": "1789047620000", "cTime": "1789047620000", "posSide": "short", "pnl": "8.31", "fee": "-0.10"},
        )
        finish = MagicMock()

        class ImmediateRoot:
            @staticmethod
            def after(_delay: int, callback: object) -> None:
                callback()

        app = SimpleNamespace(
            client=MagicMock(),
            root=ImmediateRoot(),
            _finish_historical_manual_close_repair=finish,
        )
        app.client.get_order.return_value = status
        backfill_result = SimpleNamespace(added_record_count=1)
        with patch("okx_quant.ui_shell._deserialize_strategy_config_snapshot", return_value=config), patch(
            "okx_quant.ui_shell.load_history_cache_records", return_value=[]
        ), patch("okx_quant.ui_shell.save_history_cache_records") as save_cache, patch(
            "okx_quant.strategy_trade_ledger_backfill.parse_trade_rounds_for_history_record", return_value=[round_info]
        ), patch(
            "okx_quant.strategy_trade_ledger_backfill.backfill_strategy_trade_ledger", return_value=backfill_result
        ):
            QuantApp._historical_manual_close_repair_worker(
                app,
                [history],
                set(),
                {"ReapAi": SimpleNamespace()},
            )

        app.client.get_order.assert_called_once()
        saved_rows = save_cache.call_args.args[3]
        self.assertEqual(saved_rows[0]["api_name"], "ReapAi")
        self.assertEqual(saved_rows[0]["order_id"], "EXIT-240")
        finish.assert_called_once_with(1, 1, 0, [])

    def test_build_strategy_trade_reconciliation_result_estimates_missing_net_pnl_from_prices(self) -> None:
        session = self._make_session()
        session.strategy_name = "EMA dynamic"
        session.symbol = "BTC-USDT-SWAP"
        session.direction_label = "只做多"
        session.trade_count = 2
        session.win_count = 1
        session.net_pnl_total = Decimal("19.52")
        session.config = SimpleNamespace(
            trade_inst_id="BTC-USDT-SWAP",
            inst_id="BTC-USDT-SWAP",
            environment="demo",
            run_mode="trade",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            position_mode="long_short",
            signal_mode="long_only",
            strategy_id="ema_dynamic_order_long",
        )
        prefix = _session_order_prefixes(session)[0]
        open_ms = int(datetime(2026, 6, 14, 22, 34, 4).timestamp() * 1000)
        close_ms = int(datetime(2026, 6, 16, 3, 18, 52).timestamp() * 1000)
        trade = StrategyTradeRuntimeState(
            round_id="round-3",
            signal_bar_at=datetime(2026, 6, 14, 21, 0, 0),
            opened_logged_at=datetime(2026, 6, 14, 22, 34, 4),
            entry_order_id="1001",
            entry_client_order_id=f"{prefix}ent061414000286663",
            entry_price=Decimal("63992.7"),
            size=Decimal("4.72"),
            protective_algo_cl_ord_id=f"{prefix}slg061414000286664",
            current_stop_price=Decimal("66576.8"),
            reconciliation_started=True,
        )
        snapshot = StrategyTradeReconciliationSnapshot(
            effective_environment="demo",
            order_history=[
                SimpleNamespace(
                    client_order_id=f"{prefix}ent061414000286663",
                    algo_client_order_id="",
                    order_id="1001",
                    algo_id="",
                    inst_id="BTC-USDT-SWAP",
                    side="buy",
                    pos_side="long",
                    filled_size=Decimal("4.72"),
                    actual_size=Decimal("4.72"),
                    avg_price=Decimal("63992.7"),
                    actual_price=Decimal("63992.7"),
                    price=Decimal("63992.7"),
                    fee=Decimal("-0.45"),
                    pnl=None,
                    state="filled",
                    update_time=open_ms,
                    created_time=open_ms,
                ),
                SimpleNamespace(
                    client_order_id="",
                    algo_client_order_id=f"{prefix}slg061414000286664",
                    order_id="3001",
                    algo_id="4001",
                    inst_id="BTC-USDT-SWAP",
                    side="sell",
                    pos_side="long",
                    filled_size=Decimal("4.72"),
                    actual_size=Decimal("4.72"),
                    avg_price=Decimal("66576.8"),
                    actual_price=Decimal("66576.8"),
                    price=Decimal("66576.8"),
                    fee=None,
                    pnl=None,
                    state="filled",
                    update_time=close_ms,
                    created_time=close_ms,
                ),
            ],
            fills=[],
            position_history=[],
            account_bills=[],
        )
        snapshot.position_instruments = {
            "BTC-USDT-SWAP": Instrument(
                inst_id="BTC-USDT-SWAP",
                inst_type="SWAP",
                tick_size=Decimal("0.1"),
                lot_size=Decimal("1"),
                min_size=Decimal("1"),
                state="live",
                settle_ccy="USDT",
                ct_val=Decimal("0.01"),
                ct_mult=Decimal("1"),
                ct_val_ccy="BTC",
            )
        }
        app = SimpleNamespace(
            _next_strategy_trade_ledger_record_id=lambda session_, round_id, closed_at: "T03",
            _is_funding_fee_bill=QuantApp._is_funding_fee_bill,
            _position_instruments={},
        )
        app._estimate_strategy_trade_gross_pnl = lambda current_session, current_snapshot, **kwargs: (
            QuantApp._estimate_strategy_trade_gross_pnl(
                app,
                current_session,
                current_snapshot,
                **kwargs,
            )
        )

        result = QuantApp._build_strategy_trade_reconciliation_result(app, session, trade, snapshot)

        self.assertEqual(result.ledger_record.record_id, "T03")
        self.assertEqual(result.ledger_record.gross_pnl, Decimal("121.96952"))
        self.assertEqual(result.ledger_record.net_pnl, Decimal("121.51952"))
        self.assertIn("净盈亏=+121.52", result.attribution_summary)
        self.assertIn("累计净盈亏=+141.04", result.cumulative_summary)

    def test_build_strategy_trade_reconciliation_result_falls_back_to_position_history_fee_and_funding(self) -> None:
        session = self._make_session()
        prefix = _session_order_prefixes(session)[0]
        open_ms = int(datetime(2026, 6, 21, 10, 0, 0).timestamp() * 1000)
        close_ms = int(datetime(2026, 6, 21, 13, 0, 0).timestamp() * 1000)
        trade = StrategyTradeRuntimeState(
            round_id="round-fallback",
            signal_bar_at=datetime(2026, 6, 21, 9, 0, 0),
            opened_logged_at=datetime(2026, 6, 21, 10, 0, 0),
            entry_order_id="1001",
            entry_client_order_id=f"{prefix}ent062110000000001",
            entry_price=Decimal("1754.83"),
            size=Decimal("2.2"),
            protective_algo_cl_ord_id=f"{prefix}slg062110000000002",
            current_stop_price=Decimal("1732.84"),
            reconciliation_started=True,
        )
        snapshot = StrategyTradeReconciliationSnapshot(
            effective_environment="demo",
            order_history=[
                SimpleNamespace(
                    client_order_id=f"{prefix}ent062110000000001",
                    algo_client_order_id="",
                    order_id="1001",
                    algo_id="",
                    inst_id="ETH-USDT-SWAP",
                    side="sell",
                    pos_side="net",
                    filled_size=Decimal("2.2"),
                    actual_size=Decimal("2.2"),
                    avg_price=Decimal("1754.83"),
                    actual_price=Decimal("1754.83"),
                    price=Decimal("1754.83"),
                    fee=Decimal("-0.14"),
                    pnl=None,
                    state="filled",
                    update_time=open_ms,
                    created_time=open_ms,
                ),
                SimpleNamespace(
                    client_order_id="",
                    algo_client_order_id=f"{prefix}slg062110000000002",
                    order_id="2001",
                    algo_id="3001",
                    inst_id="ETH-USDT-SWAP",
                    side="buy",
                    pos_side="net",
                    filled_size=Decimal("2.2"),
                    actual_size=Decimal("2.2"),
                    avg_price=Decimal("1732.84"),
                    actual_price=Decimal("1732.84"),
                    price=Decimal("1732.84"),
                    fee=None,
                    pnl=None,
                    state="filled",
                    update_time=close_ms,
                    created_time=close_ms,
                ),
            ],
            fills=[
                SimpleNamespace(
                    inst_id="ETH-USDT-SWAP",
                    order_id="1001",
                    fill_time=open_ms,
                    fill_price=Decimal("1754.83"),
                    fill_size=Decimal("2.2"),
                    fill_fee=Decimal("-0.14"),
                    pnl=None,
                ),
            ],
            position_history=[
                SimpleNamespace(
                    inst_id="ETH-USDT-SWAP",
                    update_time=close_ms,
                    close_avg_price=Decimal("1732.84"),
                    pnl=Decimal("4.84"),
                    realized_pnl=Decimal("4.71"),
                    fee=Decimal("-0.01"),
                    funding_fee=Decimal("0.02"),
                )
            ],
            account_bills=[],
        )
        app = SimpleNamespace(
            _next_strategy_trade_ledger_record_id=lambda session_, round_id, closed_at: "T04",
            _is_funding_fee_bill=QuantApp._is_funding_fee_bill,
        )

        result = QuantApp._build_strategy_trade_reconciliation_result(app, session, trade, snapshot)

        self.assertEqual(result.ledger_record.exit_fee, Decimal("-0.01"))
        self.assertEqual(result.ledger_record.funding_fee, Decimal("0.02"))
        self.assertEqual(result.ledger_record.gross_pnl, Decimal("4.84"))
        self.assertEqual(result.ledger_record.net_pnl, Decimal("4.71"))
        self.assertIn("平仓手续费=-0.01", result.attribution_summary)
        self.assertIn("净盈亏=+4.71", result.attribution_summary)

    def test_upsert_strategy_trade_ledger_record_dedupes_same_round(self) -> None:
        existing = StrategyTradeLedgerRecord(
            record_id="legacy-1",
            history_record_id="H01",
            session_id="S01",
            api_name="moni",
            strategy_id="ema_dynamic_order_long",
            strategy_name="EMA dynamic",
            symbol="ETH-USDT-SWAP",
            direction_label="long_only",
            run_mode_label="demo",
            environment="demo",
            closed_at=datetime(2026, 5, 23, 2, 45, 32),
            round_id="S01-1",
            opened_at=datetime(2026, 5, 22, 0, 36, 57),
            entry_order_id="1001",
            exit_order_id="2001",
        )
        incoming = StrategyTradeLedgerRecord(
            record_id="S01-1",
            history_record_id="H01",
            session_id="S01",
            api_name="moni",
            strategy_id="ema_dynamic_order_long",
            strategy_name="EMA dynamic",
            symbol="ETH-USDT-SWAP",
            direction_label="long_only",
            run_mode_label="demo",
            environment="demo",
            closed_at=datetime(2026, 5, 23, 2, 45, 32),
            round_id="S01-1",
            opened_at=datetime(2026, 5, 22, 0, 36, 57),
            entry_order_id="1001",
            exit_order_id="2001",
        )
        app = SimpleNamespace(
            _strategy_trade_ledger_records=[existing],
            _strategy_trade_ledger_by_id={existing.record_id: existing},
            _save_strategy_trade_ledger_records=MagicMock(),
            _strategy_trade_ledger_business_key=lambda record: QuantApp._strategy_trade_ledger_business_key(record),
            _strategy_trade_ledger_same_trade=lambda left, right: QuantApp._strategy_trade_ledger_same_trade(left, right),
        )

        QuantApp._upsert_strategy_trade_ledger_record(app, incoming)

        self.assertEqual(len(app._strategy_trade_ledger_records), 1)
        self.assertEqual(app._strategy_trade_ledger_records[0].record_id, "S01-1")
        self.assertEqual(set(app._strategy_trade_ledger_by_id.keys()), {"S01-1"})
        app._save_strategy_trade_ledger_records.assert_called_once()

    def test_dedupe_strategy_trade_ledger_prefers_native_settlement_over_log_backfill(self) -> None:
        native = StrategyTradeLedgerRecord(
            record_id="S01-round-1",
            history_record_id="H01",
            session_id="S01",
            api_name="reap",
            strategy_id="ema55_slope_short",
            strategy_name="均线斜率做空",
            symbol="ETH-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            environment="live",
            closed_at=datetime(2026, 7, 18, 1, 12, 9),
            round_id="S01-202607172100",
            opened_at=datetime(2026, 7, 17, 21, 0, 23),
            entry_order_id="ENTRY-1",
            exit_order_id="EXIT-1",
            summary_note="本地止损触发 | 原始结算",
        )
        recovered = StrategyTradeLedgerRecord(
            record_id="recovered-1",
            history_record_id="H01",
            session_id="S01",
            api_name="reap",
            strategy_id="ema55_slope_short",
            strategy_name="均线斜率做空",
            symbol="ETH-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            environment="live",
            closed_at=datetime(2026, 7, 18, 1, 12, 9),
            opened_at=datetime(2026, 7, 17, 21, 0, 23),
            entry_order_id="ENTRY-1",
            exit_order_id="EXIT-1",
            summary_note="回补自会话日志；手续费来源=估算",
        )
        app = SimpleNamespace(
            _strategy_trade_ledger_same_trade=lambda left, right: QuantApp._strategy_trade_ledger_same_trade(left, right),
            _strategy_trade_ledger_record_quality=lambda record: QuantApp._strategy_trade_ledger_record_quality(record),
        )

        result = QuantApp._dedupe_strategy_trade_ledger_records(app, [recovered, native])

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].record_id, "S01-round-1")

        # Once replaced, the old placeholder's order ID can no longer match.
        from dataclasses import replace

        placeholder = replace(recovered, exit_order_id="OLD")
        other = replace(native, record_id="other", round_id="round-2", entry_order_id="ENTRY-2", exit_order_id="OLD")
        result = QuantApp._dedupe_strategy_trade_ledger_records(app, [placeholder, native, other])
        self.assertEqual({row.record_id for row in result}, {"S01-round-1", "other"})

    def test_dedupe_strategy_trade_ledger_matches_recovery_session_by_exchange_order(self) -> None:
        original = StrategyTradeLedgerRecord(
            record_id="S238-round-1",
            history_record_id="H238",
            session_id="S238",
            api_name="fanxiaodong",
            strategy_id="ema_dynamic_order_long",
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            environment="live",
            closed_at=datetime(2026, 9, 21, 19, 15, 15),
            round_id="S238-20260918061639",
            opened_at=datetime(2026, 9, 18, 6, 16, 39),
            entry_order_id="3900000000000000001",
            entry_client_order_id="entry-original",
            exit_order_id="3900000000000000002",
            protective_algo_id="algo-original",
        )
        recovery = StrategyTradeLedgerRecord(
            record_id="S250-round-1",
            history_record_id="H250",
            session_id="S250",
            api_name="fanxiaodong",
            strategy_id="ema_dynamic_order_long",
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            environment="live",
            closed_at=datetime(2026, 9, 21, 19, 15, 15),
            round_id="S250-recovered",
            opened_at=datetime(2026, 9, 18, 6, 16, 39),
            entry_order_id="3900000000000000001",
            entry_client_order_id="entry-recovery",
            exit_order_id="3900000000000000002",
            protective_algo_id="algo-recovery",
        )
        app = SimpleNamespace(
            _strategy_trade_ledger_same_trade=lambda left, right: QuantApp._strategy_trade_ledger_same_trade(left, right),
            _strategy_trade_ledger_record_quality=lambda record: QuantApp._strategy_trade_ledger_record_quality(record),
        )

        result = QuantApp._dedupe_strategy_trade_ledger_records(app, [original, recovery])

        self.assertEqual(len(result), 1)

    def test_session_display_financials_uses_same_ledger_scope_as_pnl_dialog(self) -> None:
        older = StrategyTradeLedgerRecord(
            record_id="old",
            history_record_id="H-old",
            session_id="S209",
            api_name="reap",
            strategy_id="ema55_slope_short",
            strategy_name="均线斜率做空",
            symbol="DOGE-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            environment="live",
            opened_at=datetime(2026, 6, 29, 13, 0),
            closed_at=datetime(2026, 6, 30, 1, 31),
            net_pnl=Decimal("-1.76"),
            gross_pnl=Decimal("-1.48"),
            entry_fee=Decimal("-0.20"),
            exit_fee=Decimal("-0.08"),
            funding_fee=Decimal("0"),
            close_reason="本地止损触发",
        )
        current = StrategyTradeLedgerRecord(
            record_id="current",
            history_record_id="H-current",
            session_id="S245",
            api_name="reap",
            strategy_id="ema55_slope_short",
            strategy_name="均线斜率做空",
            symbol="DOGE-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            environment="live",
            opened_at=datetime(2026, 9, 10, 10, 0),
            closed_at=datetime(2026, 9, 10, 11, 0),
            net_pnl=Decimal("2.50"),
            gross_pnl=Decimal("2.70"),
            entry_fee=Decimal("-0.10"),
            exit_fee=Decimal("-0.10"),
            funding_fee=Decimal("0"),
            close_reason="斜率转正平仓",
        )
        session = SimpleNamespace(
            trade_count=0,
            win_count=0,
            gross_pnl_total=Decimal("0"),
            fee_total=Decimal("0"),
            funding_total=Decimal("0"),
            net_pnl_total=Decimal("0"),
            last_net_pnl=None,
            last_close_reason="",
        )
        app = SimpleNamespace(_strategy_live_chart_ledger_records=lambda _session: [older, current])

        result = QuantApp._session_display_financials(app, session)

        self.assertEqual(result[0], 2)
        self.assertEqual(result[1], 1)
        self.assertEqual(result[5], Decimal("0.74"))
        self.assertEqual(result[6], Decimal("2.50"))
        self.assertEqual(result[7], "斜率转正平仓")

    def test_apply_financial_totals_keeps_decimal_zero_when_trade_ledger_is_empty(self) -> None:
        target = SimpleNamespace(
            trade_count=99,
            win_count=88,
            gross_pnl_total=Decimal("1"),
            fee_total=Decimal("1"),
            funding_total=Decimal("1"),
            net_pnl_total=Decimal("1"),
            last_close_reason="old",
        )

        QuantApp._apply_financial_totals(SimpleNamespace(), target, [])

        self.assertEqual(target.trade_count, 0)
        self.assertEqual(target.win_count, 0)
        self.assertEqual(target.gross_pnl_total, Decimal("0"))
        self.assertEqual(target.fee_total, Decimal("0"))
        self.assertEqual(target.funding_total, Decimal("0"))
        self.assertEqual(target.net_pnl_total, Decimal("0"))
        self.assertEqual(target.last_close_reason, "")

    def test_hydrate_recoverable_strategy_sessions_restores_session_financials_from_trade_ledger(self) -> None:
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            trade_inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("1"),
            atr_take_multiplier=Decimal("2"),
            order_size=Decimal("0"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            risk_amount=Decimal("4"),
            run_mode="trade",
            tp_sl_mode="exchange",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
        )
        record = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            strategy_name="EMA dynamic",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            started_at=datetime(2026, 6, 20, 15, 0, 26),
            history_record_id="H01",
            log_file_path=None,
            recovery_root_dir=Path("D:/qqokx/recovery/S01"),
            config_snapshot=_serialize_strategy_config_snapshot(config),
            runtime_state={},
            updated_at=datetime(2026, 6, 20, 15, 10, 0),
        )
        ledger_record = StrategyTradeLedgerRecord(
            record_id="T01",
            history_record_id="H01",
            session_id="S01",
            api_name="moni",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            strategy_name="EMA dynamic",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            environment="demo",
            closed_at=datetime(2026, 6, 20, 15, 8, 0),
            round_id="round-1",
            net_pnl=Decimal("12.34"),
            gross_pnl=Decimal("12.50"),
            entry_fee=Decimal("-0.08"),
            exit_fee=Decimal("-0.08"),
            funding_fee=Decimal("0"),
            close_reason="止盈",
        )
        app = SimpleNamespace(
            _recoverable_strategy_sessions={"S01": record},
            sessions={},
            _strategy_trade_ledger_records=[ledger_record],
            _build_notifier=lambda *_args, **_kwargs: object(),
            _build_session_notifier=lambda *_args, **_kwargs: object(),
            _format_strategy_symbol_display=lambda signal_symbol, trade_symbol: trade_symbol or signal_symbol,
            _create_session_engine=lambda **_kwargs: SimpleNamespace(),
            _strategy_session_supports_recovery=lambda _config: True,
            _update_session_counter_from_session_id=MagicMock(),
            _upsert_session_row=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
        )
        app._update_session_continuity_state = lambda session, message, observed_at: QuantApp._update_session_continuity_state(
            session, message, observed_at=observed_at
        )
        app._apply_financial_totals = lambda target, records: QuantApp._apply_financial_totals(app, target, records)
        app._refresh_session_financials_from_trade_ledger = (
            lambda session: QuantApp._refresh_session_financials_from_trade_ledger(app, session)
        )

        with patch("okx_quant.ui.get_strategy_definition", return_value=SimpleNamespace(name="EMA dynamic", default_signal_label="只做多")):
            QuantApp._hydrate_recoverable_strategy_sessions(app)

        session = app.sessions["S01"]
        self.assertEqual(session.history_record_id, "H01")
        self.assertEqual(session.trade_count, 1)
        self.assertEqual(session.win_count, 1)
        self.assertEqual(session.gross_pnl_total, Decimal("12.50"))
        self.assertEqual(session.net_pnl_total, Decimal("12.34"))
        self.assertEqual(session.last_net_pnl, Decimal("12.34"))
        self.assertEqual(session.last_close_reason, "止盈")
        app._upsert_session_row.assert_called_once_with(session)
        app._sync_strategy_history_from_session.assert_called_once_with(session)


class _FastEvent:
    def wait(self, timeout: float | None = None) -> bool:
        return False


class _Var:
    def __init__(self, value: str = "") -> None:
        self._value = value

    def get(self) -> str:
        return self._value

    def set(self, value: str) -> None:
        self._value = value


class _LabelStub:
    def __init__(self, text: str = "") -> None:
        self.text = text

    def configure(self, **kwargs: object) -> None:
        if "text" in kwargs:
            self.text = str(kwargs["text"])


class _GridWidgetStub:
    def __init__(self) -> None:
        self.visible = True

    @staticmethod
    def winfo_exists() -> bool:
        return True

    def grid(self, *_args: object, **_kwargs: object) -> None:
        self.visible = True

    def grid_remove(self) -> None:
        self.visible = False


class _TextConfigureStub:
    def __init__(self) -> None:
        self.height: int | None = None

    def configure(self, **kwargs: object) -> None:
        if "height" in kwargs:
            self.height = int(kwargs["height"])


class _RowConfigureStub:
    def __init__(self) -> None:
        self.weights: dict[int, int] = {}

    def rowconfigure(self, index: int, weight: int = 0) -> None:
        self.weights[index] = weight


class _PaneStub:
    def __init__(self, width: int = 1600, height: int = 900) -> None:
        self.width = width
        self.height = height
        self.sash_positions: dict[int, int] = {}

    @staticmethod
    def winfo_exists() -> bool:
        return True

    def winfo_width(self) -> int:
        return self.width

    def winfo_height(self) -> int:
        return self.height

    def sashpos(self, index: int, value: int) -> None:
        self.sash_positions[index] = value


class _RootUpdateStub:
    @staticmethod
    def update_idletasks() -> None:
        return


class _SessionTreeStub:
    def __init__(self) -> None:
        self.rows: dict[str, dict[str, object]] = {}
        self._selection: list[str] = []
        self.focused: str | None = None
        self.seen: str | None = None
        self.headings: dict[str, dict[str, object]] = {}
        self.columns = (
            "session",
            "trader",
            "email",
            "api",
            "account_equity",
            "source_type",
            "strategy",
            "mode",
            "symbol",
            "bar",
            "direction",
            "risk_amount",
            "open_qty",
            "live_pnl",
            "pnl",
            "last_pnl",
            "status",
            "started",
        )
        self.displaycolumns: tuple[str, ...] | str = "#all"

    @staticmethod
    def winfo_exists() -> bool:
        return True

    def exists(self, iid: str) -> bool:
        return iid in self.rows

    @staticmethod
    def identify_column(_x: int) -> str:
        return "#1"

    @staticmethod
    def identify_row(_y: int) -> str:
        return ""

    def item(self, iid: str, option: str | None = None, **kwargs: object):
        row = self.rows.setdefault(iid, {})
        if kwargs:
            row.update(kwargs)
            return None
        if option is None:
            return row
        return row.get(option)

    def insert(
        self,
        _parent: str,
        _index: object,
        *,
        iid: str,
        values: tuple[object, ...],
        tags: tuple[str, ...] = (),
        text: str = "",
    ) -> None:
        self.rows[iid] = {"values": values, "tags": tags, "text": text}

    def delete(self, iid: str) -> None:
        self.rows.pop(iid, None)
        self._selection = [item for item in self._selection if item != iid]
        if self.focused == iid:
            self.focused = None
        if self.seen == iid:
            self.seen = None

    def move(self, iid: str, _parent: str, index: int) -> None:
        if iid not in self.rows:
            return
        items = list(self.rows.items())
        current_index = next((offset for offset, (row_id, _row) in enumerate(items) if row_id == iid), None)
        if current_index is None:
            return
        row = items.pop(current_index)
        safe_index = max(0, min(int(index), len(items)))
        items.insert(safe_index, row)
        self.rows = dict(items)

    def get_children(self) -> tuple[str, ...]:
        return tuple(self.rows.keys())

    def selection(self) -> tuple[str, ...]:
        return tuple(self._selection)

    def selection_set(self, iid: str) -> None:
        self._selection = [iid]

    def focus(self, iid: str | None = None):
        if iid is None:
            return self.focused or ""
        self.focused = iid

    def see(self, iid: str) -> None:
        self.seen = iid

    def heading(self, column: str, **kwargs: object) -> None:
        self.headings[column] = kwargs

    def cget(self, key: str):
        if key == "columns":
            return self.columns
        if key == "displaycolumns":
            return self.displaycolumns
        raise KeyError(key)


class TraderWaveLockTest(TestCase):
    def test_trader_wave_lock_signal_from_session_uses_signal_mode(self) -> None:
        session = SimpleNamespace(config=SimpleNamespace(signal_mode="long_only"), direction_label="双向")

        resolved = QuantApp._trader_wave_lock_signal_from_session(session)

        self.assertEqual(resolved, "long")

    def test_trader_desk_sync_open_trade_state_sets_wave_lock_signal(self) -> None:
        run = TraderRunState(trader_id="T002", status="running", armed_session_id="S01")
        slot = TraderSlotRecord(
            slot_id="slot-1",
            trader_id="T002",
            session_id="S01",
            api_name="moni",
            strategy_name="EMA",
            symbol="BTC-USDT-SWAP",
            status="watching",
        )
        trade = StrategyTradeRuntimeState(
            round_id="S01-1",
            opened_logged_at=datetime(2026, 4, 30, 8, 37, 0),
            entry_price=Decimal("95200"),
            size=Decimal("0.01"),
        )
        session = SimpleNamespace(
            session_id="S01",
            trader_id="T002",
            trader_slot_id="slot-1",
            direction_label="只做多",
            config=SimpleNamespace(signal_mode="long_only"),
            active_trade=trade,
        )
        app = SimpleNamespace(
            _trader_desk_slot_for_session=lambda session_id, trader_slot_id="": slot,
            _trader_desk_run_by_id=lambda trader_id, create=False: run,
            _trader_desk_add_event=lambda trader_id, message, level="info": None,
            _save_trader_desk_snapshot=MagicMock(),
            _ensure_trader_watcher=MagicMock(),
        )

        QuantApp._trader_desk_sync_open_trade_state(app, session)

        self.assertEqual(run.armed_session_id, "")
        self.assertEqual(run.wave_lock_signal, "long")
        app._ensure_trader_watcher.assert_called_once_with("T002")

    def test_ensure_trader_watcher_skips_start_when_wave_lock_active(self) -> None:
        draft = TraderDraftRecord(
            trader_id="T002",
            template_payload={"strategy_id": "ema_dynamic_long"},
            total_quota=Decimal("1"),
            unit_quota=Decimal("0.1"),
            quota_steps=10,
        )
        run = TraderRunState(trader_id="T002", status="running", wave_lock_signal="long")
        app = SimpleNamespace(
            _trader_desk_draft_by_id=lambda trader_id: draft,
            _trader_desk_run_by_id=lambda trader_id: run,
            _trader_desk_slots=[],
            _cleanup_stale_trader_watchers=MagicMock(),
            _is_trader_wave_lock_active=lambda _draft, _run: True,
            _trader_desk_start_slot=MagicMock(),
            _enqueue_log=MagicMock(),
        )

        QuantApp._ensure_trader_watcher(app, "T002")

        app._trader_desk_start_slot.assert_not_called()


class PositionRealizedUsdtColumnTest(TestCase):
    def test_position_realized_pnl_usdt_converts_native_currency(self) -> None:
        position = SimpleNamespace(realized_pnl=Decimal("0.001"), margin_ccy="BTC", inst_id="BTC-USDT", inst_type="SPOT")

        self.assertEqual(_position_realized_pnl_usdt(position, {"BTC": Decimal("100000")}), Decimal("100"))

    def test_build_group_row_values_includes_realized_usdt_slot(self) -> None:
        values = _build_group_row_values(
            "组合",
            {
                "count": 2,
                "size_display": "1.5 BTC",
                "option_side_display": "--",
                "upl": Decimal("0.012"),
                "upl_usdt": Decimal("1200"),
                "realized": Decimal("0.001"),
                "realized_usdt": Decimal("100"),
                "market_value_usdt": Decimal("50000"),
                "pnl_currency": "BTC",
                "imr": None,
                "mmr": None,
                "delta": None,
                "gamma": None,
                "vega": None,
                "theta": None,
                "theta_usdt": None,
            },
        )

        self.assertEqual(values[20], "+0.00100000")
        self.assertEqual(values[21], "+100")

    def test_insert_position_row_includes_realized_usdt_value(self) -> None:
        app = SimpleNamespace(
            position_tree=_SessionTreeStub(),
            _upl_usdt_prices={"BTC": Decimal("100000")},
            _position_instruments={},
            _position_tickers={},
            _position_row_payloads={},
            _current_position_note_summary=lambda _position: "减仓观察",
        )
        position = SimpleNamespace(
            inst_id="BTC-USDT",
            inst_type="SPOT",
            pos_side="net",
            position=Decimal("0.5"),
            avail_position=Decimal("0.5"),
            mgn_mode="cross",
            leverage=None,
            avg_price=Decimal("100000"),
            mark_price=Decimal("101000"),
            last_price=Decimal("101000"),
            unrealized_pnl=Decimal("0.01"),
            unrealized_pnl_ratio=None,
            realized_pnl=Decimal("0.001"),
            liquidation_price=None,
            margin_ratio=None,
            initial_margin=None,
            maintenance_margin=None,
            delta=None,
            gamma=None,
            vega=None,
            theta=None,
            margin_ccy="BTC",
        )

        QuantApp._insert_position_row(app, app.position_tree, "", position, "P01")

        self.assertEqual(app.position_tree.rows["P01"]["values"][19], "+0.00100000")
        self.assertEqual(app.position_tree.rows["P01"]["values"][20], "+100")
        self.assertEqual(app.position_tree.rows["P01"]["values"][-1], "减仓观察")


class PositionNotesLifecycleTest(TestCase):
    def _make_position(self, *, inst_id: str = "BTC-USD-260501-77000-C", pos_side: str = "short", mgn_mode: str = "cross"):
        return SimpleNamespace(inst_id=inst_id, inst_type="OPTION", pos_side=pos_side, mgn_mode=mgn_mode)

    def _make_position_history(
        self,
        *,
        inst_id: str = "BTC-USD-260501-77000-C",
        update_time: int = 2_000,
        pos_side: str = "short",
        direction: str = "short",
        mgn_mode: str = "cross",
        close_size: Decimal = Decimal("0.2"),
        close_avg_price: Decimal = Decimal("0.03"),
    ):
        return SimpleNamespace(
            inst_id=inst_id,
            inst_type="OPTION",
            update_time=update_time,
            pos_side=pos_side,
            direction=direction,
            mgn_mode=mgn_mode,
            close_size=close_size,
            close_avg_price=close_avg_price,
            raw={},
        )

    def test_reconcile_current_position_note_records_marks_missing_after_successful_refresh(self) -> None:
        position = self._make_position()
        current_key = _position_note_current_key("moni", "demo", position)
        current_notes = {
            current_key: _build_current_position_note_record(
                profile_name="moni",
                environment="demo",
                position=position,
                note="观察仓位",
                now_ms=1_000,
            )
        }

        changed = _reconcile_current_position_note_records(
            current_notes,
            profile_name="moni",
            environment="demo",
            positions=[],
            now_ms=3_000,
        )

        self.assertTrue(changed)
        self.assertEqual(current_notes[current_key]["missing_success_count"], 1)
        self.assertEqual(current_notes[current_key]["missing_started_at_ms"], 3_000)

    def test_inherit_position_history_notes_copies_current_note_for_partial_close(self) -> None:
        position = self._make_position()
        current_key = _position_note_current_key("moni", "demo", position)
        current_notes = {
            current_key: _build_current_position_note_record(
                profile_name="moni",
                environment="demo",
                position=position,
                note="周五前减 gamma",
                now_ms=1_000,
            )
        }
        history_item = self._make_position_history(update_time=2_000)
        history_notes: dict[str, dict[str, object]] = {}

        changed = _inherit_position_history_notes(
            current_notes,
            history_notes,
            profile_name="moni",
            environment="demo",
            position_history=[history_item],
            now_ms=2_500,
        )

        history_key = _position_history_note_key("moni", "demo", history_item)
        self.assertTrue(changed)
        self.assertEqual(history_notes[history_key]["note"], "周五前减 gamma")
        self.assertEqual(current_notes[current_key]["linked_history_keys"], [history_key])

    def test_prune_closed_current_position_notes_waits_for_history_after_missing(self) -> None:
        position = self._make_position()
        current_key = _position_note_current_key("moni", "demo", position)
        current_notes = {
            current_key: _build_current_position_note_record(
                profile_name="moni",
                environment="demo",
                position=position,
                note="平仓后复盘",
                now_ms=1_000,
            )
        }
        current_notes[current_key]["missing_success_count"] = 2
        current_notes[current_key]["missing_started_at_ms"] = 4_000
        history_item = self._make_position_history(update_time=3_500)
        history_key = _position_history_note_key("moni", "demo", history_item)
        history_notes = {
            history_key: _build_history_position_note_record(
                profile_name="moni",
                environment="demo",
                item=history_item,
                note="旧快照",
                now_ms=3_500,
                source_current_key=current_key,
            )
        }
        current_notes[current_key]["linked_history_keys"] = [history_key]

        changed = _prune_closed_current_position_notes(
            current_notes,
            history_notes,
            profile_name="moni",
            environment="demo",
        )
        self.assertFalse(changed)
        self.assertIn(current_key, current_notes)

        history_notes[history_key]["update_time"] = 4_500
        changed = _prune_closed_current_position_notes(
            current_notes,
            history_notes,
            profile_name="moni",
            environment="demo",
        )

        self.assertTrue(changed)
        self.assertNotIn(current_key, current_notes)

    def test_filter_positions_matches_note_keyword(self) -> None:
        position = self._make_position(inst_id="BTC-USD-260501-77000-C", pos_side="short", mgn_mode="cross")
        filtered = _filter_positions(
            [position],
            inst_type="",
            keyword="gamma",
            note_texts={_position_tree_row_id(position): "观察 gamma"},
        )
        self.assertEqual(len(filtered), 1)

    def test_filter_position_history_items_matches_note_keyword(self) -> None:
        history_item = self._make_position_history()

        filtered = _filter_position_history_items(
            [history_item],
            keyword="复盘",
            note_texts_by_index={0: "晚点复盘这一腿"},
        )

        self.assertEqual(len(filtered), 1)

    def test_parse_position_history_local_date(self) -> None:
        self.assertIsNone(_parse_position_history_local_date(""))
        self.assertIsNone(_parse_position_history_local_date("not-a-date"))
        from datetime import date as date_cls

        self.assertEqual(_parse_position_history_local_date(" 2025-01-01 "), date_cls(2025, 1, 1))

    def test_filter_position_history_items_local_date_range_inclusive(self) -> None:
        from datetime import date as date_cls
        from datetime import datetime

        d0 = int(datetime(2024, 12, 31, 12, 0, 0).timestamp() * 1000)
        d1 = int(datetime(2025, 1, 2, 12, 0, 0).timestamp() * 1000)
        a = self._make_position_history(update_time=d0)
        b = self._make_position_history(update_time=d1, inst_id="BTC-USD-260501-78000-C")

        filtered = _filter_position_history_items(
            [a, b],
            range_start_local=date_cls(2025, 1, 1),
            range_end_local=date_cls(2025, 12, 31),
        )
        self.assertEqual(len(filtered), 1)
        self.assertEqual(filtered[0][1].inst_id, b.inst_id)

    def test_format_position_note_summary_truncates_multi_line_notes(self) -> None:
        summary = _format_position_note_summary("第一行\n第二行 gamma 观察", limit=10)

        self.assertTrue(summary.endswith("…"))


class PositionZoomSelectionSyncTest(TestCase):
    def test_on_position_selected_ignores_programmatic_main_sync(self) -> None:
        tree = _SessionTreeStub()
        tree.selection_set("P01")
        app = SimpleNamespace(
            position_tree=tree,
            _position_selection_syncing=False,
            _positions_view_rendering=False,
            _position_selection_suppressed_item_id="P01",
            _refresh_position_detail_panel=MagicMock(),
        )

        QuantApp._on_position_selected(app)

        self.assertIsNone(app._position_selection_suppressed_item_id)
        app._refresh_position_detail_panel.assert_not_called()

    def test_on_positions_zoom_selected_ignores_reentrant_sync(self) -> None:
        tree = _SessionTreeStub()
        tree.selection_set("P01")
        app = SimpleNamespace(
            _positions_zoom_tree=tree,
            _positions_view_rendering=False,
            _position_selection_syncing=True,
            _positions_zoom_selection_suppressed_item_id=None,
            _positions_zoom_selected_item_id=None,
            _refresh_positions_zoom_detail=MagicMock(),
            _update_positions_zoom_search_shortcuts=MagicMock(),
            position_tree=_SessionTreeStub(),
        )

        QuantApp._on_positions_zoom_selected(app)

        self.assertIsNone(app._positions_zoom_selected_item_id)
        app._refresh_positions_zoom_detail.assert_not_called()
        app._update_positions_zoom_search_shortcuts.assert_not_called()

    def test_on_positions_zoom_selected_ignores_programmatic_zoom_sync(self) -> None:
        zoom_tree = _SessionTreeStub()
        zoom_tree.selection_set("P01")
        app = SimpleNamespace(
            _positions_zoom_tree=zoom_tree,
            _positions_view_rendering=False,
            _position_selection_syncing=False,
            _positions_zoom_selection_suppressed_item_id="P01",
            _positions_zoom_selected_item_id=None,
            _refresh_positions_zoom_detail=MagicMock(),
            _update_positions_zoom_search_shortcuts=MagicMock(),
            position_tree=_SessionTreeStub(),
        )

        QuantApp._on_positions_zoom_selected(app)

        self.assertEqual(app._positions_zoom_selected_item_id, "P01")
        self.assertIsNone(app._positions_zoom_selection_suppressed_item_id)
        app._refresh_positions_zoom_detail.assert_not_called()
        app._update_positions_zoom_search_shortcuts.assert_not_called()

    def test_on_positions_zoom_selected_syncs_main_selection_and_refreshes_detail(self) -> None:
        zoom_tree = _SessionTreeStub()
        zoom_tree.rows["P01"] = {"values": (), "tags": (), "text": ""}
        zoom_tree.selection_set("P01")
        main_tree = _SessionTreeStub()
        main_tree.rows["P01"] = {"values": (), "tags": (), "text": ""}
        app = SimpleNamespace(
            _positions_zoom_tree=zoom_tree,
            _positions_view_rendering=False,
            _position_selection_syncing=False,
            _positions_zoom_selection_suppressed_item_id=None,
            _positions_zoom_selected_item_id=None,
            _refresh_positions_zoom_detail=MagicMock(),
            _refresh_position_detail_panel=MagicMock(),
            _update_positions_zoom_search_shortcuts=MagicMock(),
            position_tree=main_tree,
        )
        app._sync_position_tree_selection = lambda item_id: QuantApp._sync_position_tree_selection(app, item_id)

        QuantApp._on_positions_zoom_selected(app)

        self.assertEqual(app._positions_zoom_selected_item_id, "P01")
        self.assertEqual(main_tree.selection(), ("P01",))
        self.assertEqual(app._position_selection_suppressed_item_id, "P01")
        app._refresh_position_detail_panel.assert_called_once()
        app._update_positions_zoom_search_shortcuts.assert_called_once()

    def test_refresh_position_detail_panel_skips_zoom_reselect_when_already_selected(self) -> None:
        zoom_tree = _SessionTreeStub()
        zoom_tree.rows["P01"] = {"values": (), "tags": (), "text": ""}
        zoom_tree.selection_set("P01")
        main_tree = _SessionTreeStub()
        main_tree.selection_set("P01")
        position = SimpleNamespace(inst_id="BTC-USD-260501-77000-C", inst_type="OPTION")
        app = SimpleNamespace(
            position_tree=main_tree,
            _positions_zoom_tree=zoom_tree,
            _position_selection_syncing=False,
            _positions_view_rendering=False,
            _positions_zoom_selection_suppressed_item_id=None,
            _upl_usdt_prices={},
            _position_instruments={},
            position_detail_text=_Var(""),
            _position_detail_panel=SimpleNamespace(),
            _position_row_payloads={"P01": {"kind": "position", "item": position, "label": "", "metrics": None}},
            _selected_position_payload=lambda: {"kind": "position", "item": position, "label": "", "metrics": None},
            _current_position_note_text=lambda _position: "",
            _set_readonly_text=MagicMock(),
            _refresh_positions_zoom_detail=MagicMock(),
            _refresh_protection_window_view=MagicMock(),
        )
        app._sync_positions_zoom_selection = lambda item_id: QuantApp._sync_positions_zoom_selection(app, item_id)

        with patch("okx_quant.ui._build_position_detail_text", return_value="detail"):
            QuantApp._refresh_position_detail_panel(app)

        self.assertEqual(zoom_tree.selection(), ("P01",))
        app._refresh_positions_zoom_detail.assert_called_once()
        app._refresh_protection_window_view.assert_called_once()
        app._set_readonly_text.assert_called_once()


class SelectedSessionDetailRefreshTest(TestCase):
    def test_update_launcher_selection_summary_formats_current_target(self) -> None:
        app = SimpleNamespace(
            strategy_name=_Var("EMA 动态委托做多"),
            symbol=_Var("eth-usdt-swap"),
            bar=_Var("1H"),
            signal_mode_label=_Var("只做多"),
            launcher_strategy_title_text=_Var(""),
            launcher_selection_summary_text=_Var(""),
        )

        QuantApp._update_launcher_selection_summary(app)

        self.assertEqual(app.launcher_strategy_title_text.get(), app.strategy_name.get())
        self.assertEqual(app.launcher_selection_summary_text.get(), "ETH-USDT-SWAP | 周期 1H | 方向 只做多")
        return

        self.assertEqual(
            app.launcher_selection_summary_text.get(),
            "待启动：EMA 动态委托做多\n标的：ETH-USDT-SWAP | 周期：1H | 方向：只做多",
        )

    def test_apply_launcher_manual_visibility_updates_row_weights(self) -> None:
        launcher_frame = _RowConfigureStub()
        start_frame = _GridWidgetStub()
        info_frame = _GridWidgetStub()
        app = SimpleNamespace(
            _launcher_frame=launcher_frame,
            _launcher_start_frame=start_frame,
            _launcher_strategy_info_frame=info_frame,
            _launcher_manual_toggle_text=_Var("展开手动参数"),
            _launcher_manual_visible=False,
            _watch_mode_enabled=False,
        )

        QuantApp._apply_launcher_manual_visibility(app)
        self.assertFalse(start_frame.visible)
        self.assertFalse(info_frame.visible)
        self.assertEqual(launcher_frame.weights[1], 0)
        self.assertEqual(app._launcher_manual_toggle_text.get(), "展开手动参数")

        app._launcher_manual_visible = True
        QuantApp._apply_launcher_manual_visibility(app)
        self.assertTrue(start_frame.visible)
        self.assertFalse(info_frame.visible)
        self.assertEqual(launcher_frame.weights[1], 1)
        self.assertEqual(app._launcher_manual_toggle_text.get(), "收起手动参数")

    def test_apply_watch_mode_layout_toggles_compact_sections(self) -> None:
        compact = _GridWidgetStub()
        rail = _GridWidgetStub()
        detail = _GridWidgetStub()
        positions_table = _GridWidgetStub()
        log_text = _TextConfigureStub()
        app = SimpleNamespace(
            _watch_mode_enabled=False,
            _watch_mode_button_text=_Var("盯盘模式"),
            _launcher_frame=_RowConfigureStub(),
            _launcher_compact_frame=compact,
            _launcher_watch_rail_frame=rail,
            _launcher_start_frame=_GridWidgetStub(),
            _launcher_strategy_info_frame=_GridWidgetStub(),
            _launcher_manual_toggle_text=_Var("展开手动参数"),
            _launcher_manual_visible=False,
            _session_detail_frame=detail,
            _positions_table_frame=positions_table,
            log_text=log_text,
        )
        app._apply_launcher_manual_visibility = lambda: QuantApp._apply_launcher_manual_visibility(app)

        QuantApp._apply_watch_mode_layout(app)
        self.assertEqual(app._watch_mode_button_text.get(), "盯盘模式")
        self.assertTrue(compact.visible)
        self.assertFalse(rail.visible)
        self.assertTrue(detail.visible)
        self.assertTrue(positions_table.visible)
        self.assertEqual(log_text.height, 10)

        app._watch_mode_enabled = True
        QuantApp._apply_watch_mode_layout(app)
        self.assertEqual(app._watch_mode_button_text.get(), "退出盯盘")
        self.assertFalse(compact.visible)
        self.assertTrue(rail.visible)
        self.assertFalse(detail.visible)
        self.assertTrue(positions_table.visible)
        self.assertEqual(log_text.height, 5)

    def test_apply_layout_sash_positions_expands_left_pane_for_manual_mode(self) -> None:
        main_pane = _PaneStub(width=1600)
        sessions_pane = _PaneStub(height=900)
        app = SimpleNamespace(
            root=_RootUpdateStub(),
            _main_body_pane=main_pane,
            _sessions_pane=sessions_pane,
            _watch_mode_enabled=False,
            _launcher_manual_visible=False,
        )

        QuantApp._apply_layout_sash_positions(app)
        self.assertEqual(main_pane.sash_positions[0], int(1600 * 0.16))
        self.assertEqual(sessions_pane.sash_positions[0], int(900 * 0.67))

        app._launcher_manual_visible = True
        QuantApp._apply_layout_sash_positions(app)
        self.assertEqual(main_pane.sash_positions[0], int(1600 * 0.30))
        self.assertEqual(sessions_pane.sash_positions[0], int(900 * 0.67))

    def test_set_readonly_text_preserves_scroll_when_requested(self) -> None:
        class _FakeText:
            def __init__(self, y_position: float = 0.0) -> None:
                self.content = ""
                self.y_position = y_position
                self.state = "disabled"

            def winfo_exists(self) -> bool:
                return True

            def yview(self) -> tuple[float, float]:
                return (self.y_position, min(self.y_position + 0.2, 1.0))

            def yview_moveto(self, fraction: float) -> None:
                self.y_position = fraction

            def configure(self, **kwargs: object) -> None:
                state = kwargs.get("state")
                if isinstance(state, str):
                    self.state = state

            def delete(self, _start: str, _end: str) -> None:
                self.content = ""
                self.y_position = 0.0

            def insert(self, _index: str, text: str) -> None:
                self.content = text
                self.y_position = 0.0

        widget = _FakeText(y_position=0.58)

        QuantApp._set_readonly_text(SimpleNamespace(), widget, "updated", preserve_scroll=True)

        self.assertEqual(widget.content, "updated")
        self.assertEqual(widget.y_position, 0.58)
        self.assertEqual(widget.state, "disabled")

    def test_refresh_selected_session_details_preserves_scroll_for_same_session(self) -> None:
        session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            status="running",
            runtime_status="等待信号",
            strategy_id="ema",
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            started_at=datetime(2026, 4, 26, 8, 0, 0),
            stopped_at=None,
            ended_reason="",
            config=object(),
            log_file_path="",
            last_message="最新日志",
            last_message_at=None,
            last_runtime_heartbeat_at=None,
            trade_count=1,
            win_count=1,
            gross_pnl_total=Decimal("1"),
            fee_total=Decimal("0.1"),
            funding_total=Decimal("0"),
            net_pnl_total=Decimal("0.9"),
            last_net_pnl=None,
            last_close_reason="",
        )
        app = SimpleNamespace(
            _selected_session=lambda: session,
            selected_session_text=_Var(""),
            _selected_session_detail=SimpleNamespace(),
            _selected_session_detail_session_id="S01",
            _session_live_pnl_snapshot=lambda _session: (None, None),
            _session_position_cache_note=lambda _session: "",
            _session_recovery_reason_text=lambda _session: "",
            _session_runtime_heartbeat_expected=lambda _session: False,
            _session_runtime_heartbeat_note=lambda _session: "",
            _build_strategy_detail_text=MagicMock(return_value="detail"),
            _set_readonly_text=MagicMock(),
            notify_enabled=_Var(True),
        )

        with patch("okx_quant.ui._serialize_strategy_config_snapshot", return_value={}), patch.object(
            QuantApp,
            "_build_duplicate_launch_conflict_warning",
            return_value="",
        ), patch.object(
            QuantApp,
            "_duplicate_launch_conflicts_for",
            return_value=[],
        ):
            QuantApp._refresh_selected_session_details(app)

        app._set_readonly_text.assert_called_once_with(
            app._selected_session_detail,
            "detail",
            preserve_scroll=True,
        )
        self.assertEqual(app._selected_session_detail_session_id, "S01")

    def test_refresh_selected_session_details_skips_rewrite_when_text_unchanged(self) -> None:
        session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            status="running",
            runtime_status="等待信号",
            strategy_id="ema",
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            started_at=datetime(2026, 4, 26, 8, 0, 0),
            stopped_at=None,
            ended_reason="",
            config=object(),
            log_file_path="",
            last_message="最新日志",
            last_message_at=None,
            last_runtime_heartbeat_at=None,
            trade_count=1,
            win_count=1,
            gross_pnl_total=Decimal("1"),
            fee_total=Decimal("0.1"),
            funding_total=Decimal("0"),
            net_pnl_total=Decimal("0.9"),
            last_net_pnl=None,
            last_close_reason="",
        )
        app = SimpleNamespace(
            _selected_session=lambda: session,
            selected_session_text=_Var("detail"),
            _selected_session_detail=SimpleNamespace(),
            _selected_session_detail_session_id="S01",
            _session_live_pnl_snapshot=lambda _session: (None, None),
            _session_position_cache_note=lambda _session: "",
            _session_recovery_reason_text=lambda _session: "",
            _session_runtime_heartbeat_expected=lambda _session: False,
            _session_runtime_heartbeat_note=lambda _session: "",
            _build_strategy_detail_text=MagicMock(return_value="detail"),
            _set_readonly_text=MagicMock(),
            notify_enabled=_Var(True),
        )

        with patch("okx_quant.ui._serialize_strategy_config_snapshot", return_value={}), patch.object(
            QuantApp,
            "_build_duplicate_launch_conflict_warning",
            return_value="",
        ), patch.object(
            QuantApp,
            "_duplicate_launch_conflicts_for",
            return_value=[],
        ):
            QuantApp._refresh_selected_session_details(app)

        app._set_readonly_text.assert_not_called()
        self.assertEqual(app._selected_session_detail_session_id, "S01")

    def test_refresh_selected_session_details_resets_scroll_for_new_session(self) -> None:
        session = SimpleNamespace(
            session_id="S02",
            api_name="moni",
            status="running",
            runtime_status="等待信号",
            strategy_id="ema",
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            started_at=datetime(2026, 4, 26, 8, 0, 0),
            stopped_at=None,
            ended_reason="",
            config=object(),
            log_file_path="",
            last_message="最新日志",
            last_message_at=None,
            last_runtime_heartbeat_at=None,
            trade_count=1,
            win_count=1,
            gross_pnl_total=Decimal("1"),
            fee_total=Decimal("0.1"),
            funding_total=Decimal("0"),
            net_pnl_total=Decimal("0.9"),
            last_net_pnl=None,
            last_close_reason="",
        )
        app = SimpleNamespace(
            _selected_session=lambda: session,
            selected_session_text=_Var(""),
            _selected_session_detail=SimpleNamespace(),
            _selected_session_detail_session_id="S01",
            _session_live_pnl_snapshot=lambda _session: (None, None),
            _session_position_cache_note=lambda _session: "",
            _session_recovery_reason_text=lambda _session: "",
            _session_runtime_heartbeat_expected=lambda _session: False,
            _session_runtime_heartbeat_note=lambda _session: "",
            _build_strategy_detail_text=MagicMock(return_value="detail"),
            _set_readonly_text=MagicMock(),
            notify_enabled=_Var(True),
        )

        with patch("okx_quant.ui._serialize_strategy_config_snapshot", return_value={}), patch.object(
            QuantApp,
            "_build_duplicate_launch_conflict_warning",
            return_value="",
        ), patch.object(
            QuantApp,
            "_duplicate_launch_conflicts_for",
            return_value=[],
        ):
            QuantApp._refresh_selected_session_details(app)

        app._set_readonly_text.assert_called_once_with(
            app._selected_session_detail,
            "detail",
            preserve_scroll=False,
        )
        self.assertEqual(app._selected_session_detail_session_id, "S02")

    def test_schedule_selected_session_details_refresh_coalesces_rapid_selection(self) -> None:
        root = _AfterRoot()
        app = SimpleNamespace(
            root=root,
            _selected_session_detail_refresh_job="old-job",
            _selected_session_detail_refresh_token=0,
            _refresh_selected_session_details=MagicMock(),
        )

        QuantApp._schedule_selected_session_details_refresh(app, delay_ms=45)
        first_callback = root.calls[0][1]
        QuantApp._schedule_selected_session_details_refresh(app, delay_ms=45)
        second_callback = root.calls[1][1]

        self.assertEqual(root.canceled, ["old-job", "job-1"])

        first_callback()
        app._refresh_selected_session_details.assert_not_called()

        second_callback()
        app._refresh_selected_session_details.assert_called_once_with()

    def test_build_strategy_detail_text_groups_running_parameters_and_shows_max_entries(self) -> None:
        snapshot = {
            "environment": "demo",
            "trade_mode": "cross",
            "position_mode": "net",
            "signal_mode": "short_only",
            "bar": "4H",
            "ema_type": "ema",
            "ema_period": 21,
            "trend_ema_type": "ema",
            "trend_ema_period": 55,
            "entry_reference_ema_type": "ema",
            "entry_reference_ema_period": 55,
            "take_profit_mode": "dynamic",
            "max_entries_per_trend": 2,
            "startup_chase_window_seconds": 0,
            "dynamic_two_r_break_even": True,
            "dynamic_fee_offset_enabled": True,
            "time_stop_break_even_enabled": False,
            "time_stop_break_even_bars": 10,
            "atr_period": 10,
            "atr_stop_multiplier": "2",
            "atr_take_multiplier": "4",
            "risk_amount": "20",
            "order_size": "1",
            "entry_side_mode": "follow_signal",
            "tp_sl_mode": "exchange",
            "tp_sl_trigger_type": "mark",
            "local_tp_sl_inst_id": "",
            "poll_seconds": "8",
        }
        app = SimpleNamespace(
            _snapshot_optional_text=lambda payload, key: QuantApp._snapshot_optional_text(payload, key),
            _snapshot_text=lambda payload, key, default="-": QuantApp._snapshot_text(payload, key, default),
            _snapshot_int=lambda payload, key, default=0: QuantApp._snapshot_int(payload, key, default),
            _format_strategy_symbol_display=lambda signal_symbol, trade_symbol: QuantApp._format_strategy_symbol_display(
                signal_symbol,
                trade_symbol,
            ),
            _entry_reference_ema_caption=lambda strategy_id: QuantApp._entry_reference_ema_caption(strategy_id),
            _strategy_uses_big_ema=lambda _strategy_id: False,
            _bool_label=lambda value: QuantApp._bool_label(value),
            _max_entries_detail_label=lambda value: QuantApp._max_entries_detail_label(value),
            _startup_chase_window_detail_label=lambda value: QuantApp._startup_chase_window_detail_label(value),
        )

        text = QuantApp._build_strategy_detail_text(
            app,
            session_id="S188",
            api_name="QQzhangyong",
            status="运行中",
            runtime_status="等待信号",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            strategy_name="EMA 动态委托做多",
            symbol="DOGE-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            started_at=datetime(2026, 5, 26, 16, 9, 46),
            stopped_at=None,
            ended_reason="",
            config_snapshot=snapshot,
            log_file_path="",
            last_message="等待信号",
            trade_count=3,
            win_count=2,
            gross_pnl_total=Decimal("2.6"),
            fee_total=Decimal("0.4"),
            funding_total=Decimal("0"),
            net_pnl_total=Decimal("2.2"),
            last_net_pnl=Decimal("0.8"),
            last_close_reason="",
            live_pnl=Decimal("1.25"),
            live_pnl_refreshed_at=datetime(2026, 5, 26, 16, 34, 17),
            duplicate_warning="",
            email_status_label="开",
            global_email_enabled=True,
        )

        self.assertIn("【运行概览】", text)
        self.assertIn("【收益概览】", text)
        self.assertIn("【当前参数】", text)
        self.assertIn("邮件通知：开（全局开启）", text)
        self.assertIn("最近运行状态：等待信号", text)
        self.assertIn("每波最多开仓次数：2次", text)
        self.assertIn("止盈方式：动态止盈", text)
        self.assertIn("启动追单窗口：关闭（启动不追老信号）", text)
        self.assertIn("实时浮盈亏：+1.25（参考持仓 16:34:17）", text)
        self.assertIn("上次净盈亏：+0.80", text)

    def test_build_strategy_detail_text_shows_dynamic_rule_list_for_eth_long(self) -> None:
        snapshot = {
            "environment": "demo",
            "trade_mode": "cross",
            "position_mode": "net",
            "signal_mode": "long_only",
            "bar": "1H",
            "ema_type": "ema",
            "ema_period": 21,
            "trend_ema_type": "ema",
            "trend_ema_period": 55,
            "entry_reference_ema_type": "ema",
            "entry_reference_ema_period": 55,
            "take_profit_mode": "dynamic",
            "max_entries_per_trend": 3,
            "startup_chase_window_seconds": 0,
            "dynamic_two_r_break_even": True,
            "dynamic_fee_offset_enabled": True,
            "time_stop_break_even_enabled": False,
            "time_stop_break_even_bars": 10,
            "trend_ema_close_exit_after_trigger_r_enabled": True,
            "trend_ema_close_exit_after_trigger_r": 11,
            "dynamic_protection_rules": [
                {"trigger_r": 1, "action": "break_even"},
                {
                    "trigger_r": 4,
                    "action": "lock_profit",
                    "lock_r": 1,
                    "trail_mode": "step",
                    "trail_every_r": 1,
                    "trail_add_r": 1,
                },
                {
                    "trigger_r": 11,
                    "action": "lock_profit",
                    "lock_r": 10,
                    "trail_mode": "step",
                    "trail_every_r": 1,
                    "trail_add_r": 1,
                },
            ],
            "atr_period": 10,
            "atr_stop_multiplier": "2",
            "atr_take_multiplier": "4",
            "risk_amount": "20",
            "order_size": "1",
            "entry_side_mode": "follow_signal",
            "tp_sl_mode": "exchange",
            "tp_sl_trigger_type": "mark",
            "local_tp_sl_inst_id": "",
            "poll_seconds": "8",
        }
        app = SimpleNamespace(
            _snapshot_optional_text=lambda payload, key: QuantApp._snapshot_optional_text(payload, key),
            _snapshot_text=lambda payload, key, default="-": QuantApp._snapshot_text(payload, key, default),
            _snapshot_int=lambda payload, key, default=0: QuantApp._snapshot_int(payload, key, default),
            _format_strategy_symbol_display=lambda signal_symbol, trade_symbol: QuantApp._format_strategy_symbol_display(
                signal_symbol,
                trade_symbol,
            ),
            _entry_reference_ema_caption=lambda strategy_id: QuantApp._entry_reference_ema_caption(strategy_id),
            _strategy_uses_big_ema=lambda _strategy_id: False,
            _bool_label=lambda value: QuantApp._bool_label(value),
            _max_entries_detail_label=lambda value: QuantApp._max_entries_detail_label(value),
            _startup_chase_window_detail_label=lambda value: QuantApp._startup_chase_window_detail_label(value),
        )

        text = QuantApp._build_strategy_detail_text(
            app,
            session_id="S620",
            api_name="QQzhangyong",
            status="运行中",
            runtime_status="等待信号",
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            started_at=datetime(2026, 6, 16, 9, 0, 0),
            stopped_at=None,
            ended_reason="",
            config_snapshot=snapshot,
            log_file_path="",
            last_message="等待信号",
            trade_count=0,
            win_count=0,
            gross_pnl_total=Decimal("0"),
            fee_total=Decimal("0"),
            funding_total=Decimal("0"),
            net_pnl_total=Decimal("0"),
            last_close_reason="",
            live_pnl=None,
            live_pnl_refreshed_at=None,
            duplicate_warning="",
            email_status_label="开",
            global_email_enabled=True,
        )

        self.assertIn("挂单参考线：EMA55", text)
        self.assertIn("每波最多开仓次数：3次", text)
        self.assertIn("动态保护规则：1R -> 保本 + 双向手续费", text)
        self.assertIn("11R -> 锁 10R + 双向手续费；之后每 1R 再上移 1R", text)
        self.assertIn("时间保本：关闭（当前设定 10 根，仅保存参数，不会启用）", text)
        self.assertIn("趋势EMA离场：开启，达到 11R 后，若收盘跌破趋势EMA则平仓", text)


class SessionLivePnlSummaryTest(TestCase):
    def test_refresh_positions_queues_latest_profile_request_while_busy(self) -> None:
        demo_label = next(label for label, value in ENV_OPTIONS.items() if value == "demo")
        app = SimpleNamespace(
            _positions_refreshing=True,
            _positions_refresh_request=None,
            _current_credentials_or_none=lambda: SimpleNamespace(profile_name="desk"),
            environment_label=_Var(demo_label),
            _current_credential_profile=lambda: "desk",
            positions_summary_text=_Var(),
            _apply_positions=MagicMock(),
            _positions_refresh_health=RefreshHealthState("鎸佷粨"),
            _refresh_all_refresh_badges=MagicMock(),
        )

        QuantApp.refresh_positions(app)

        self.assertIsNotNone(app._positions_refresh_request)
        credentials, environment, profile_name = app._positions_refresh_request
        self.assertEqual("desk", credentials.profile_name)
        self.assertEqual("demo", environment)
        self.assertEqual("desk", profile_name)

    def test_drain_pending_positions_refresh_request_starts_next_worker(self) -> None:
        app = SimpleNamespace(
            _positions_refresh_request=(SimpleNamespace(profile_name="desk"), "demo", "desk"),
            _positions_refreshing=False,
            _positions_refresh_generation=0,
            _mark_api_switch_refresh_step=MagicMock(),
            positions_summary_text=_Var(),
            _refresh_positions_worker=MagicMock(),
            _apply_positions_error=MagicMock(),
        )

        with patch("okx_quant.ui.submit_refresh_query") as submit:
            QuantApp._drain_pending_positions_refresh_request(app)

        self.assertIsNone(app._positions_refresh_request)
        self.assertTrue(app._positions_refreshing)
        self.assertEqual(1, app._positions_refresh_generation)
        app._mark_api_switch_refresh_step.assert_called_once_with("positions", "running")
        submit.assert_called_once()
        self.assertIs(app, submit.call_args.args[0])
        self.assertEqual("desk", submit.call_args.args[2].profile_name)
        self.assertEqual(("demo", "desk", 1), submit.call_args.args[3:])

    def test_session_position_snapshot_targets_only_lists_missing_profiles(self) -> None:
        refreshed_at = datetime(2026, 4, 23, 19, 5, 0)
        app = SimpleNamespace(
            sessions={
                "S01": SimpleNamespace(
                    session_id="S01",
                    api_name="moni",
                    config=SimpleNamespace(environment="demo"),
                    engine=SimpleNamespace(is_running=True),
                    stop_cleanup_in_progress=False,
                    status="杩愯涓?",
                ),
                "S02": SimpleNamespace(
                    session_id="S02",
                    api_name="desk",
                    config=SimpleNamespace(environment="live"),
                    engine=SimpleNamespace(is_running=True),
                    stop_cleanup_in_progress=False,
                    status="杩愯涓?",
                ),
            },
            _positions_snapshot_by_profile={
                "moni": ProfilePositionSnapshot(
                    api_name="moni",
                    effective_environment="demo",
                    positions=[],
                    upl_usdt_prices={},
                    refreshed_at=refreshed_at,
                )
            },
        )

        targets = QuantApp._session_position_snapshot_targets(app)

        self.assertEqual([("desk", "live")], targets)

    def test_session_position_snapshot_targets_refreshes_stale_active_trade_profile(self) -> None:
        checked_at = datetime(2026, 4, 23, 19, 6, 1)
        session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            config=SimpleNamespace(environment="demo"),
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            active_trade=SimpleNamespace(size=Decimal("1")),
        )
        app = SimpleNamespace(
            sessions={"S01": session},
            _positions_snapshot_by_profile={
                "moni": ProfilePositionSnapshot(
                    api_name="moni",
                    effective_environment="demo",
                    positions=[],
                    upl_usdt_prices={},
                    refreshed_at=datetime(2026, 4, 23, 19, 5, 0),
                )
            },
            _session_position_snapshot_force_refresh_keys=set(),
        )

        targets = QuantApp._session_position_snapshot_targets(app, now=checked_at, max_age_seconds=60)

        self.assertEqual([("moni", "demo")], targets)

    def test_session_position_snapshot_targets_keeps_idle_profile_cache_without_polling(self) -> None:
        checked_at = datetime(2026, 4, 23, 20, 5, 0)
        session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            config=SimpleNamespace(environment="demo"),
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            active_trade=None,
        )
        app = SimpleNamespace(
            sessions={"S01": session},
            _positions_snapshot_by_profile={
                "moni": ProfilePositionSnapshot(
                    api_name="moni",
                    effective_environment="demo",
                    positions=[],
                    upl_usdt_prices={},
                    refreshed_at=datetime(2026, 4, 23, 19, 5, 0),
                )
            },
            _session_position_snapshot_force_refresh_keys=set(),
        )

        targets = QuantApp._session_position_snapshot_targets(app, now=checked_at, max_age_seconds=60)

        self.assertEqual([], targets)

    def test_session_position_snapshot_targets_respects_failed_attempt_cooldown(self) -> None:
        checked_at = datetime(2026, 4, 23, 19, 6, 0)
        session = SimpleNamespace(
            session_id="S01",
            api_name="desk",
            config=SimpleNamespace(environment="live"),
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            active_trade=SimpleNamespace(size=Decimal("1")),
        )
        app = SimpleNamespace(
            sessions={"S01": session},
            _positions_snapshot_by_profile={},
            _session_position_snapshot_force_refresh_keys=set(),
            _session_position_snapshot_last_attempt_at_by_key={
                ("desk", "live"): datetime(2026, 4, 23, 19, 5, 31),
            },
        )

        targets = QuantApp._session_position_snapshot_targets(app, now=checked_at, max_age_seconds=60)

        self.assertEqual([], targets)

    def test_session_position_snapshot_force_refresh_bypasses_attempt_cooldown(self) -> None:
        checked_at = datetime(2026, 4, 23, 19, 6, 0)
        session = SimpleNamespace(
            session_id="S01",
            api_name="desk",
            config=SimpleNamespace(environment="live"),
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            active_trade=SimpleNamespace(size=Decimal("1")),
        )
        app = SimpleNamespace(
            sessions={"S01": session},
            _positions_snapshot_by_profile={},
            _session_position_snapshot_force_refresh_keys={("desk", "live")},
            _session_position_snapshot_last_attempt_at_by_key={
                ("desk", "live"): datetime(2026, 4, 23, 19, 5, 59),
            },
        )

        targets = QuantApp._session_position_snapshot_targets(app, now=checked_at, max_age_seconds=60)

        self.assertEqual([("desk", "live")], targets)

    def test_position_snapshot_refresh_is_requested_only_for_position_changing_runtime_messages(self) -> None:
        self.assertTrue(QuantApp._runtime_message_requires_position_snapshot_refresh("挂单已成交 | ordId=1"))
        self.assertTrue(QuantApp._runtime_message_requires_position_snapshot_refresh("本轮持仓已结束，继续监控下一次信号。"))
        self.assertFalse(QuantApp._runtime_message_requires_position_snapshot_refresh("委托未成交，继续等待。"))
        self.assertFalse(QuantApp._runtime_message_requires_position_snapshot_refresh("等待信号"))

    def test_session_open_position_amount_text_uses_signed_coin_size(self) -> None:
        snapshot = ProfilePositionSnapshot(
            api_name="moni",
            effective_environment="demo",
            positions=[
                OkxPosition(
                    inst_id="ETH-USDT-SWAP",
                    inst_type="SWAP",
                    pos_side="long",
                    mgn_mode="cross",
                    position=Decimal("10"),
                    avail_position=Decimal("10"),
                    avg_price=Decimal("2500"),
                    mark_price=Decimal("2500"),
                    unrealized_pnl=Decimal("5"),
                    unrealized_pnl_ratio=None,
                    liquidation_price=None,
                    leverage=None,
                    margin_ccy="USDT",
                    last_price=Decimal("2500"),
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
            ],
            upl_usdt_prices={"USDT": Decimal("1")},
            refreshed_at=datetime(2026, 4, 23, 19, 5, 0),
            position_instruments={
                "ETH-USDT-SWAP": Instrument(
                    inst_id="ETH-USDT-SWAP",
                    inst_type="SWAP",
                    tick_size=Decimal("0.1"),
                    lot_size=Decimal("1"),
                    min_size=Decimal("1"),
                    state="live",
                    settle_ccy="USDT",
                    ct_val=Decimal("0.1"),
                    ct_mult=Decimal("1"),
                    ct_val_ccy="ETH",
                )
            },
        )
        session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            config=SimpleNamespace(trade_inst_id="ETH-USDT-SWAP", inst_id="ETH-USDT-SWAP", environment="demo", signal_mode="long_only"),
        )
        app = SimpleNamespace(
            _position_instruments={},
            _positions_snapshot_for_session=lambda current: snapshot if current is session else None,
        )

        text = QuantApp._session_open_position_amount_text(app, session)

        self.assertEqual(text, "1 ETH")

    def test_session_open_position_amount_text_returns_negative_for_short(self) -> None:
        snapshot = ProfilePositionSnapshot(
            api_name="moni",
            effective_environment="demo",
            positions=[
                OkxPosition(
                    inst_id="BTC-USDT-SWAP",
                    inst_type="SWAP",
                    pos_side="short",
                    mgn_mode="cross",
                    position=Decimal("20"),
                    avail_position=Decimal("20"),
                    avg_price=Decimal("100000"),
                    mark_price=Decimal("100000"),
                    unrealized_pnl=Decimal("-5"),
                    unrealized_pnl_ratio=None,
                    liquidation_price=None,
                    leverage=None,
                    margin_ccy="USDT",
                    last_price=Decimal("100000"),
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
            ],
            upl_usdt_prices={"USDT": Decimal("1")},
            refreshed_at=datetime(2026, 4, 23, 19, 5, 0),
            position_instruments={
                "BTC-USDT-SWAP": Instrument(
                    inst_id="BTC-USDT-SWAP",
                    inst_type="SWAP",
                    tick_size=Decimal("0.1"),
                    lot_size=Decimal("1"),
                    min_size=Decimal("1"),
                    state="live",
                    settle_ccy="USDT",
                    ct_val=Decimal("0.01"),
                    ct_mult=Decimal("1"),
                    ct_val_ccy="BTC",
                )
            },
        )
        session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            config=SimpleNamespace(trade_inst_id="BTC-USDT-SWAP", inst_id="BTC-USDT-SWAP", environment="demo", signal_mode="short_only"),
        )
        app = SimpleNamespace(
            _position_instruments={},
            _positions_snapshot_for_session=lambda current: snapshot if current is session else None,
        )

        text = QuantApp._session_open_position_amount_text(app, session)

        self.assertEqual(text, "-0.2 BTC")

    def test_session_open_position_amount_text_hides_stale_snapshot_after_terminal_message(self) -> None:
        snapshot = ProfilePositionSnapshot(
            api_name="moni",
            effective_environment="demo",
            positions=[
                SimpleNamespace(
                    inst_id="BTC-USDT-SWAP",
                    pos_side="long",
                    position=Decimal("1"),
                    margin_ccy="USDT",
                )
            ],
            upl_usdt_prices={},
            refreshed_at=datetime(2026, 4, 23, 19, 5, 0),
        )
        session = SimpleNamespace(
            active_trade=None,
            last_message="累计净盈亏=+14.40",
            runtime_status="等待信号",
            api_name="moni",
            config=SimpleNamespace(
                trade_inst_id="BTC-USDT-SWAP",
                inst_id="BTC-USDT-SWAP",
                environment="demo",
                signal_mode="long_only",
            ),
        )
        app = SimpleNamespace(
            _positions_snapshot_for_session=lambda _session: snapshot,
        )

        text = QuantApp._session_open_position_amount_text(app, session)

        self.assertEqual(text, "-")

    def test_refresh_session_live_pnl_cache_allocates_same_position_by_trade_size(self) -> None:
        refreshed_at = datetime(2026, 4, 23, 19, 5, 0)
        snapshot = ProfilePositionSnapshot(
            api_name="moni",
            effective_environment="demo",
            positions=[
                SimpleNamespace(
                    inst_id="ETH-USDT-SWAP",
                    pos_side="long",
                    position=Decimal("3"),
                    unrealized_pnl=Decimal("30"),
                    margin_ccy="USDT",
                )
            ],
            upl_usdt_prices={"USDT": Decimal("1")},
            refreshed_at=refreshed_at,
        )
        session_one = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            config=SimpleNamespace(trade_inst_id="ETH-USDT-SWAP", inst_id="ETH-USDT-SWAP", environment="demo", signal_mode="long_only"),
            active_trade=SimpleNamespace(size=Decimal("1")),
        )
        session_two = SimpleNamespace(
            session_id="S02",
            api_name="moni",
            config=SimpleNamespace(trade_inst_id="ETH-USDT-SWAP", inst_id="ETH-USDT-SWAP", environment="demo", signal_mode="long_only"),
            active_trade=SimpleNamespace(size=Decimal("2")),
        )
        app = SimpleNamespace(
            sessions={"S01": session_one, "S02": session_two},
            _positions_snapshot_by_profile={"moni": snapshot},
            _session_live_pnl_cache={},
        )
        app._positions_snapshot_for_session = lambda session: QuantApp._positions_snapshot_for_session(app, session)

        QuantApp._refresh_session_live_pnl_cache(app)

        self.assertEqual(app._session_live_pnl_cache["S01"], (Decimal("10"), refreshed_at))
        self.assertEqual(app._session_live_pnl_cache["S02"], (Decimal("20"), refreshed_at))

    def test_refresh_running_session_summary_includes_live_and_net_totals(self) -> None:
        refreshed_at = datetime(2026, 4, 23, 19, 6, 0)
        active_session = SimpleNamespace(
            session_id="S01",
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            net_pnl_total=Decimal("5.5"),
        )
        waiting_session = SimpleNamespace(
            session_id="S02",
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            net_pnl_total=Decimal("-1.25"),
        )
        app = SimpleNamespace(
            sessions={"S01": active_session, "S02": waiting_session},
            _session_live_pnl_cache={
                "S01": (Decimal("3.25"), refreshed_at),
                "S02": (None, None),
            },
            session_summary_text=_Var(),
            _refresh_session_live_pnl_cache=lambda: None,
            _session_live_pnl_snapshot=lambda session: app._session_live_pnl_cache.get(session.session_id, (None, None)),
            _session_counts_toward_running_summary=lambda session: QuantApp._session_counts_toward_running_summary(session),
        )

        QuantApp._refresh_running_session_summary(app)

        text = app.session_summary_text.get()
        self.assertIn("多策略合计：2 个策略", text)
        self.assertIn("实时浮盈亏=+3.25", text)
        self.assertIn("净盈亏=+4.25", text)
        self.assertIn("浮盈覆盖 1/2", text)
        self.assertIn("参考持仓 19:06:00", text)
 
    def test_refresh_running_session_summary_appends_visible_count_when_filtered(self) -> None:
        trader_session = SimpleNamespace(
            session_id="S01",
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            net_pnl_total=Decimal("2"),
            trader_id="TR001",
            config=SimpleNamespace(run_mode="trade"),
        )
        signal_session = SimpleNamespace(
            session_id="S02",
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            net_pnl_total=Decimal("0"),
            trader_id="",
            config=SimpleNamespace(run_mode="signal_only"),
        )
        app = SimpleNamespace(
            sessions={"S01": trader_session, "S02": signal_session},
            _session_live_pnl_cache={"S01": (None, None), "S02": (None, None)},
            session_summary_text=_Var(),
            running_session_filter=_Var("交易员策略"),
            _refresh_session_live_pnl_cache=lambda: None,
            _session_live_pnl_snapshot=lambda session: app._session_live_pnl_cache.get(session.session_id, (None, None)),
            _session_counts_toward_running_summary=lambda session: QuantApp._session_counts_toward_running_summary(session),
        )

        QuantApp._refresh_running_session_summary(app)

        self.assertIn("当前筛选 交易员策略 1条", app.session_summary_text.get())

    def test_refresh_running_session_summary_uses_selected_api_only(self) -> None:
        reap_session = SimpleNamespace(
            session_id="S01",
            api_name="ReapAi",
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            net_pnl_total=Decimal("12"),
            trader_id="",
            config=SimpleNamespace(run_mode="trade"),
        )
        xhb_session = SimpleNamespace(
            session_id="S02",
            api_name="xhb",
            engine=SimpleNamespace(is_running=True),
            stop_cleanup_in_progress=False,
            status="运行中",
            net_pnl_total=Decimal("-5"),
            trader_id="",
            config=SimpleNamespace(run_mode="trade"),
        )
        app = SimpleNamespace(
            sessions={"S01": reap_session, "S02": xhb_session},
            _session_live_pnl_cache={"S01": (Decimal("2"), None), "S02": (Decimal("-1"), None)},
            session_summary_text=_Var(),
            running_session_filter=_Var("全部"),
            running_session_api_filter=_Var("xhb"),
            _refresh_session_live_pnl_cache=lambda: None,
            _session_live_pnl_snapshot=lambda session: app._session_live_pnl_cache.get(session.session_id, (None, None)),
            _session_counts_toward_running_summary=lambda session: QuantApp._session_counts_toward_running_summary(session),
        )

        QuantApp._refresh_running_session_summary(app)

        text = app.session_summary_text.get()
        self.assertIn("多策略合计：1 个策略", text)
        self.assertIn("实时浮盈亏=-1.00", text)
        self.assertIn("净盈亏=-5.00", text)
        self.assertNotIn("+12.00", text)
        self.assertIn("当前筛选 API xhb 1条", text)


class RunningSessionFilterTest(TestCase):
    def test_session_category_label_distinguishes_regular_trader_and_signal_watch(self) -> None:
        regular_session = SimpleNamespace(trader_id="", config=SimpleNamespace(run_mode="trade"))
        trader_session = SimpleNamespace(trader_id="TR001", config=SimpleNamespace(run_mode="trade"))
        signal_session = SimpleNamespace(trader_id="", config=SimpleNamespace(run_mode="signal_only"))

        self.assertEqual(QuantApp._session_category_label(regular_session), "普通量化")
        self.assertEqual(QuantApp._session_category_label(trader_session), "交易员策略")
        self.assertEqual(QuantApp._session_category_label(signal_session), "信号观察台")

    def test_upsert_session_row_hides_row_when_session_does_not_match_filter(self) -> None:
        session = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            strategy_name="EMA 动态委托做多",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            net_pnl_total=Decimal("0"),
            display_status="等待信号",
            started_at=datetime(2026, 4, 24, 11, 45, 26),
            status="运行中",
            engine=SimpleNamespace(is_running=True),
            config=SimpleNamespace(run_mode="trade"),
            trader_id="",
        )
        tree = _SessionTreeStub()
        tree.insert("", "end", iid="S01", values=("old",), tags=())
        app = SimpleNamespace(
            session_tree=tree,
            running_session_filter=_Var("交易员策略"),
            _session_live_pnl_snapshot=lambda _session: (None, None),
            _session_open_position_amount_text=lambda _session: "-",
            sessions={"S01": session},
        )

        QuantApp._upsert_session_row(app, session)

        self.assertFalse(app.session_tree.exists("S01"))

    def test_running_session_api_filter_options_include_active_api_names(self) -> None:
        app = SimpleNamespace(
            sessions={
                "S01": SimpleNamespace(api_name="moni"),
                "S02": SimpleNamespace(api_name="QQzhangyong"),
                "S03": SimpleNamespace(api_name=""),
            },
            running_session_api_filter=_Var("全部API"),
        )

        options = QuantApp._running_session_api_filter_options(app)

        self.assertEqual(options[0], "全部API")
        self.assertIn("moni", options)
        self.assertIn("QQzhangyong", options)
        self.assertIn("-", options)

    def test_session_matches_running_filter_combines_source_and_api(self) -> None:
        session = SimpleNamespace(
            api_name="moni",
            trader_id="",
            config=SimpleNamespace(run_mode="trade"),
        )
        app = SimpleNamespace(
            sessions={"S01": session},
            running_session_filter=_Var("普通量化"),
            running_session_api_filter=_Var("moni"),
        )
        app._running_session_api_filter_options = lambda: QuantApp._running_session_api_filter_options(app)

        self.assertTrue(QuantApp._session_matches_running_filter(app, session))

        app.running_session_api_filter.set("QQzhangyong")
        self.assertFalse(QuantApp._session_matches_running_filter(app, session))

    def test_refresh_running_session_tree_headings_marks_active_sort_column(self) -> None:
        tree = _SessionTreeStub()
        app = SimpleNamespace(
            session_tree=tree,
            _running_session_sort_column="strategy",
            _running_session_sort_descending=False,
            _on_running_session_sort_requested=lambda _column_id: None,
        )

        QuantApp._refresh_running_session_tree_headings(app)

        self.assertEqual(tree.headings["strategy"]["text"], "策略 ▲")
        self.assertIn("command", tree.headings["strategy"])

    def test_running_session_sort_request_defaults_text_columns_to_ascending(self) -> None:
        app = SimpleNamespace(
            _running_session_sort_column="started",
            _running_session_sort_descending=True,
            _refresh_running_session_tree_headings=MagicMock(),
            _refresh_running_session_tree=MagicMock(),
        )

        QuantApp._on_running_session_sort_requested(app, "strategy")

        self.assertEqual(app._running_session_sort_column, "strategy")
        self.assertFalse(app._running_session_sort_descending)
        app._refresh_running_session_tree_headings.assert_called_once_with()
        app._refresh_running_session_tree.assert_called_once_with()

    def test_refresh_running_session_tree_reorders_rows_by_strategy_name(self) -> None:
        config_a = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            risk_amount=Decimal("10"),
            strategy_id="ema_dynamic_long",
        )
        config_b = StrategyConfig(
            inst_id="BTC-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            risk_amount=Decimal("10"),
            strategy_id="ema_dynamic_short",
        )
        session_a = SimpleNamespace(
            session_id="S01",
            api_name="moni",
            trader_id="",
            strategy_name="AAA",
            symbol="ETH-USDT-SWAP",
            direction_label="只做多",
            run_mode_label="交易并下单",
            net_pnl_total=Decimal("0"),
            last_net_pnl=Decimal("0"),
            display_status="等待信号",
            started_at=datetime(2026, 4, 24, 11, 45, 26),
            status="运行中",
            engine=SimpleNamespace(is_running=True),
            config=config_a,
            email_notifications_enabled=True,
        )
        session_b = SimpleNamespace(
            session_id="S02",
            api_name="moni",
            trader_id="",
            strategy_name="BBB",
            symbol="BTC-USDT-SWAP",
            direction_label="只做空",
            run_mode_label="交易并下单",
            net_pnl_total=Decimal("0"),
            last_net_pnl=Decimal("0"),
            display_status="等待信号",
            started_at=datetime(2026, 4, 24, 11, 46, 26),
            status="运行中",
            engine=SimpleNamespace(is_running=True),
            config=config_b,
            email_notifications_enabled=True,
        )
        tree = _SessionTreeStub()
        app = SimpleNamespace(
            session_tree=tree,
            sessions={"S02": session_b, "S01": session_a},
            running_session_filter=_Var("全部"),
            notify_enabled=_Var(True),
            _running_session_sort_column="strategy",
            _running_session_sort_descending=False,
            _session_live_pnl_snapshot=lambda _session: (None, None),
            _session_open_position_amount_text=lambda _session: "-",
            _session_recovery_reason_summary=lambda _session: "",
            _session_runtime_entry_price_text=lambda _session: "-",
            _session_runtime_stop_price_text=lambda _session: "-",
            _session_runtime_take_profit_text=lambda _session: "-",
            _format_session_started_at=lambda value: QuantApp._format_session_started_at(value),
            _trader_desk_draft_by_id=lambda _trader_id: None,
            _refresh_running_session_tree_headings=lambda: None,
        )
        app._upsert_session_row = lambda session, reorder=True: QuantApp._upsert_session_row(app, session, reorder=reorder)
        app._apply_running_session_tree_sort_order = (
            lambda selected_before=None: QuantApp._apply_running_session_tree_sort_order(
                app,
                selected_before=selected_before,
            )
        )
        app._sorted_visible_running_sessions = lambda: QuantApp._sorted_visible_running_sessions(app)
        app._running_session_sort_key = lambda session, column_id: QuantApp._running_session_sort_key(
            app,
            session,
            column_id,
        )

        QuantApp._refresh_running_session_tree(app)

        self.assertEqual(tree.get_children(), ("S01", "S02"))
        self.assertEqual(tree.focused, "S01")


class _AfterRoot:
    def __init__(self) -> None:
        self.calls: list[tuple[int, object]] = []
        self.canceled: list[object] = []

    def after(self, delay: int, callback: object) -> str:
        self.calls.append((delay, callback))
        return f"job-{len(self.calls)}"

    def after_cancel(self, job: object) -> None:
        self.canceled.append(job)


class CredentialProfileEnvironmentTest(TestCase):
    def test_startup_credential_profile_name_prefers_159_and_otherwise_falls_back(self) -> None:
        app = SimpleNamespace(_credential_profiles={"real": {}, "159": {}})
        app._credential_profile_names = lambda: QuantApp._credential_profile_names(app)

        self.assertEqual(QuantApp._startup_credential_profile_name(app, "real"), "159")

        fallback_app = SimpleNamespace(_credential_profiles={"real": {}, "trade": {}})
        fallback_app._credential_profile_names = lambda: QuantApp._credential_profile_names(fallback_app)

        self.assertEqual(QuantApp._startup_credential_profile_name(fallback_app, "real"), "real")
        self.assertEqual(QuantApp._startup_credential_profile_name(fallback_app, "missing"), "real")

    def test_apply_credentials_profile_restores_environment_and_clears_effective_cache(self) -> None:
        app = SimpleNamespace(
            _credential_profiles={
                "moni": {
                    "api_key": "demo-key",
                    "secret_key": "demo-secret",
                    "passphrase": "demo-pass",
                    "environment": "demo",
                }
            },
            _loaded_credential_profile_name="real",
            _locked_credential_profiles=set(),
            api_profile_name=_Var("real"),
            api_key=_Var(),
            secret_key=_Var(),
            passphrase=_Var(),
            credential_profile_password_status_text=_Var(),
            environment_label=_Var("\u5b9e\u76d8 live"),
            _default_environment_label="\u5b9e\u76d8 live",
            _positions_effective_environment="live",
            _sync_credential_profile_combo=MagicMock(),
            _update_settings_summary=MagicMock(),
            _enqueue_log=MagicMock(),
            _api_sender_email_overrides={},
            _api_sender_override_watch_enabled=False,
            api_sender_email_override=_Var(),
        )

        def _set_credentials_fields(snapshot: dict[str, str]) -> None:
            app.api_key.set(snapshot["api_key"])
            app.secret_key.set(snapshot["secret_key"])
            app.passphrase.set(snapshot["passphrase"])

        app._set_credentials_fields = _set_credentials_fields
        app._normalized_api_sender_email_overrides = lambda: QuantApp._normalized_api_sender_email_overrides(app)
        app._resolved_api_sender_email_override = (
            lambda profile_name=None: QuantApp._resolved_api_sender_email_override(app, profile_name)
        )
        app._sync_current_api_sender_email_override = (
            lambda profile_name=None: QuantApp._sync_current_api_sender_email_override(app, profile_name)
        )
        app._normalized_environment_label = lambda label, fallback=None: QuantApp._normalized_environment_label(
            app, label, fallback=fallback
        )
        app._credential_profile_environment_value = (
            lambda profile_name, fallback="": QuantApp._credential_profile_environment_value(
                app,
                profile_name,
                fallback=fallback,
            )
        )
        app._environment_label_for_profile = lambda profile_name: QuantApp._environment_label_for_profile(app, profile_name)
        app._apply_profile_environment = lambda profile_name: QuantApp._apply_profile_environment(app, profile_name)
        app._credential_profile_requires_switch_password = lambda profile_name: QuantApp._credential_profile_requires_switch_password(
            app, profile_name
        )
        app._credential_profile_is_locked = lambda profile_name: QuantApp._credential_profile_is_locked(app, profile_name)
        app._update_current_api_profile_password_status = (
            lambda profile_name=None: QuantApp._update_current_api_profile_password_status(app, profile_name)
        )

        QuantApp._apply_credentials_profile(app, "moni", log_change=True)

        self.assertEqual(app.api_profile_name.get(), "moni")
        self.assertEqual(app.environment_label.get(), "\u6a21\u62df\u76d8 demo")
        self.assertIsNone(app._positions_effective_environment)
        self.assertEqual(app.credential_profile_password_status_text.get(), "\u5207\u6362\u5bc6\u7801\uff1a\u672a\u8bbe\u7f6e")
        self.assertEqual(
            app._last_saved_credentials,
            ("moni", "demo-key", "demo-secret", "demo-pass", "demo", "", "", "", "", "", ""),
        )
        app._enqueue_log.assert_called_once_with("API切换 | 配置=moni")

    def test_validate_strategy_session_environment_blocks_trade_launch_on_profile_mismatch(self) -> None:
        app = SimpleNamespace(
            _credential_profiles={"moni": {"environment": "demo"}},
        )
        app._credential_profile_environment_value = (
            lambda profile_name, fallback="": QuantApp._credential_profile_environment_value(
                app,
                profile_name,
                fallback=fallback,
            )
        )
        config = StrategyConfig(
            inst_id="DOGE-USDT-SWAP",
            bar="15m",
            ema_period=21,
            trend_ema_period=55,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="live",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
            run_mode="trade",
        )

        with self.assertRaisesRegex(ValueError, "API 配置 moni 当前保存的是 模拟盘 demo"):
            QuantApp._validate_strategy_session_environment(app, api_name="moni", config=config)

    def test_validate_strategy_session_environment_allows_signal_only_mismatch(self) -> None:
        app = SimpleNamespace(
            _credential_profiles={"moni": {"environment": "demo"}},
        )
        app._credential_profile_environment_value = (
            lambda profile_name, fallback="": QuantApp._credential_profile_environment_value(
                app,
                profile_name,
                fallback=fallback,
            )
        )
        config = StrategyConfig(
            inst_id="DOGE-USDT-SWAP",
            bar="15m",
            ema_period=21,
            trend_ema_period=55,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0"),
            trade_mode="cross",
            signal_mode="short_only",
            position_mode="net",
            environment="live",
            tp_sl_trigger_type="mark",
            strategy_id=STRATEGY_EMA55_SLOPE_SHORT_ID,
            run_mode="signal_only",
        )

        QuantApp._validate_strategy_session_environment(app, api_name="moni", config=config)

    def test_save_credentials_now_persists_environment_with_profile(self) -> None:
        password_snapshot = build_profile_switch_password_snapshot("desk-pass")
        app = SimpleNamespace(
            _credential_save_job=None,
            _current_credentials_state=lambda: ("real", "live-key", "live-secret", "live-pass", "live"),
            _last_saved_credentials=None,
            _credential_profiles={"real": dict(password_snapshot)},
            _locked_credential_profiles=set(),
            _auto_save_notice_shown=False,
            _sync_credential_profile_combo=MagicMock(),
            _update_settings_summary=MagicMock(),
            _enqueue_log=MagicMock(),
        )
        app._credential_profile_is_locked = lambda profile_name: QuantApp._credential_profile_is_locked(app, profile_name)

        with patch("okx_quant.ui.save_credentials_profiles_snapshot") as save_snapshot:
            QuantApp._save_credentials_now(app, silent=True)

        self.assertEqual(
            app._credential_profiles["real"],
            {
                "api_key": "live-key",
                "secret_key": "live-secret",
                "passphrase": "live-pass",
                "environment": "live",
                "spot_maker_fee_rate": "",
                "spot_taker_fee_rate": "",
                "futures_maker_fee_rate": "",
                "futures_taker_fee_rate": "",
                "option_maker_fee_rate": "",
                "option_taker_fee_rate": "",
                **password_snapshot,
            },
        )
        save_snapshot.assert_called_once()

    def test_on_environment_label_changed_schedules_profile_and_settings_save(self) -> None:
        root = _AfterRoot()
        save_credentials = MagicMock()
        save_settings = MagicMock()
        app = SimpleNamespace(
            environment_label=_Var("\u5b9e\u76d8 live"),
            _default_environment_label="\u6a21\u62df\u76d8 demo",
            _positions_effective_environment="demo",
            _update_settings_summary=MagicMock(),
            _credential_watch_enabled=True,
            _settings_watch_enabled=True,
            _credential_save_job="cred-old",
            _settings_save_job="settings-old",
            root=root,
            _save_credentials_now=save_credentials,
            _save_notification_settings_now=save_settings,
        )
        app._normalized_environment_label = lambda label, fallback=None: QuantApp._normalized_environment_label(
            app, label, fallback=fallback
        )

        QuantApp._on_environment_label_changed(app)

        self.assertEqual(app._default_environment_label, "\u5b9e\u76d8 live")
        self.assertIsNone(app._positions_effective_environment)
        self.assertEqual(root.canceled, ["cred-old", "settings-old"])
        self.assertEqual(root.calls, [(600, save_credentials), (600, save_settings)])
        self.assertEqual(app._credential_save_job, "job-1")
        self.assertEqual(app._settings_save_job, "job-2")

    def test_collect_notification_config_adds_api_recipient_without_changing_sender(self) -> None:
        app = SimpleNamespace(
            smtp_port=_Var("465"),
            recipient_emails=_Var("ops@example.com"),
            notify_enabled=_Var(True),
            smtp_host=_Var("smtp.example.com"),
            smtp_username=_Var("smtp-user"),
            smtp_password=_Var("secret"),
            sender_email=_Var("global@example.com"),
            sender_label=_Var(""),
            use_ssl=_Var(True),
            notify_trade_fills=_Var(True),
            notify_signals=_Var(True),
            notify_errors=_Var(True),
            _api_sender_email_overrides={"api2": "api2@example.com"},
        )
        app._parse_optional_port = lambda raw: QuantApp._parse_optional_port(app, raw)
        app._split_recipients = lambda raw: QuantApp._split_recipients(app, raw)
        app._normalized_api_sender_email_overrides = lambda: QuantApp._normalized_api_sender_email_overrides(app)
        app._resolved_api_sender_email_override = (
            lambda profile_name=None: QuantApp._resolved_api_sender_email_override(app, profile_name)
        )

        overridden = QuantApp._collect_notification_config(app, validate_if_enabled=True, api_profile_name="api2")
        fallback = QuantApp._collect_notification_config(app, validate_if_enabled=True, api_profile_name="api1")

        self.assertEqual(overridden.sender_email, "global@example.com")
        self.assertEqual(overridden.recipient_emails, ("ops@example.com", "api2@example.com"))
        self.assertEqual(fallback.sender_email, "global@example.com")
        self.assertEqual(fallback.recipient_emails, ("ops@example.com",))

    def test_collect_notification_config_can_force_global_sender(self) -> None:
        app = SimpleNamespace(
            smtp_port=_Var("465"),
            recipient_emails=_Var("ops@example.com"),
            notify_enabled=_Var(True),
            smtp_host=_Var("smtp.example.com"),
            smtp_username=_Var("smtp-user"),
            smtp_password=_Var("secret"),
            sender_email=_Var("global@example.com"),
            sender_label=_Var(""),
            use_ssl=_Var(True),
            notify_trade_fills=_Var(True),
            notify_signals=_Var(True),
            notify_errors=_Var(True),
            _api_sender_email_overrides={"api2": "api2@example.com"},
        )
        app._parse_optional_port = lambda raw: QuantApp._parse_optional_port(app, raw)
        app._split_recipients = lambda raw: QuantApp._split_recipients(app, raw)
        app._normalized_api_sender_email_overrides = lambda: QuantApp._normalized_api_sender_email_overrides(app)
        app._resolved_api_sender_email_override = lambda profile_name=None: QuantApp._resolved_api_sender_email_override(
            app, profile_name
        )

        config = QuantApp._collect_notification_config(
            app,
            validate_if_enabled=True,
            api_profile_name="api2",
            use_global_sender=True,
        )

        self.assertEqual(config.sender_email, "global@example.com")

    def test_strategy_status_email_rows_include_all_api_active_sessions_only(self) -> None:
        def session(session_id: str, api_name: str, status: str, running: bool) -> SimpleNamespace:
            return SimpleNamespace(
                session_id=session_id,
                api_name=api_name,
                strategy_id=STRATEGY_DYNAMIC_LONG_ID,
                strategy_name="EMA 动态委托做多",
                symbol="ETH-USDT-SWAP",
                direction_label="只做多",
                display_status="等待信号" if running else status,
                status=status,
                engine=SimpleNamespace(is_running=running),
                stop_cleanup_in_progress=False,
                config=SimpleNamespace(risk_amount=Decimal("12"), signal_mode="both"),
                net_pnl_total=Decimal("-1.2"),
                last_net_pnl=Decimal("0.5"),
                started_at=datetime(2026, 7, 18, 7, 0),
            )

        active_a = session("S02", "api-a", "运行中", True)
        active_b = session("S01", "api-b", "待恢复", False)
        stopped = session("S03", "api-c", "已停止", False)
        app = SimpleNamespace(sessions={item.session_id: item for item in (active_a, active_b, stopped)})
        app._session_live_pnl_snapshot = lambda item: (Decimal("1.25") if item.session_id == "S02" else None, None)
        app._session_open_position_amount_text = lambda item: "2 ETH" if item.session_id == "S02" else "-"
        app._session_account_total_equity_text = lambda item: "1000.00" if item.api_name == "api-a" else "500.00"
        app._session_runtime_entry_price_text = lambda item: "3000" if item.session_id == "S02" else "-"
        app._session_runtime_stop_price_text = lambda item: "2900" if item.session_id == "S02" else "-"
        app._session_runtime_take_profit_text = lambda item: "3300" if item.session_id == "S02" else "-"
        app._session_recovery_reason_summary = lambda item: "等待接管" if item.status == "待恢复" else ""
        app._format_session_started_at = lambda value: value.strftime("%m-%d %H:%M:%S")

        rows = QuantApp._strategy_status_email_rows(app)

        self.assertEqual([(row.api, row.session) for row in rows], [("api-a", "S02"), ("api-b", "S01")])
        self.assertEqual(rows[0].account_equity, "1000.00")
        self.assertEqual(rows[0].open_qty, "2 ETH")
        self.assertEqual(rows[1].status, "待恢复:等待接管")

    def test_queue_strategy_status_email_uses_raw_html_notifier(self) -> None:
        notifier = SimpleNamespace(notify_async=MagicMock())
        rows = [MagicMock()]
        content = StrategyStatusEmailContent("subject", "body", "<b>html</b>")
        app = SimpleNamespace(
            _build_strategy_status_email_notifier=lambda: notifier,
            _strategy_status_email_rows=lambda: rows,
            _enqueue_log=MagicMock(),
        )
        with patch("okx_quant.ui_shell.build_strategy_status_email", return_value=content) as build:
            queued = QuantApp._queue_strategy_status_email(
                app,
                scheduled_for=datetime(2026, 7, 18, 10, 23),
                generated_at=datetime(2026, 7, 18, 10, 23),
                is_test=True,
            )

        self.assertTrue(queued)
        build.assert_called_once()
        notifier.notify_async.assert_called_once_with("subject", "body", html_body="<b>html</b>")

    def test_manual_strategy_status_test_email_never_claims_a_schedule_slot(self) -> None:
        app = SimpleNamespace(
            _settings_window=None,
            root=object(),
            _queue_strategy_status_email=MagicMock(return_value=True),
        )
        with patch("okx_quant.strategy_status_email.claim_status_email_slot") as claim, patch(
            "okx_quant.ui.messagebox.showinfo"
        ) as showinfo:
            QuantApp.send_strategy_status_test_email(app)

        claim.assert_not_called()
        app._queue_strategy_status_email.assert_called_once()
        self.assertTrue(app._queue_strategy_status_email.call_args.kwargs["is_test"])
        showinfo.assert_called_once()

    def test_settings_window_wires_strategy_status_test_button(self) -> None:
        source = inspect.getsource(QuantApp.open_settings_window)
        self.assertIn('text="发送策略状态测试邮件"', source)
        self.assertIn("command=self.send_strategy_status_test_email", source)

    def test_strategy_status_scheduler_claims_due_slot_before_queueing(self) -> None:
        root = SimpleNamespace(after=MagicMock(return_value="next-job"))
        app = SimpleNamespace(
            root=root,
            _strategy_status_email_closing=False,
            _strategy_status_email_job=None,
            _strategy_status_email_last_check_at=datetime(2026, 7, 18, 7, 59, 50),
            _queue_strategy_status_email=MagicMock(return_value=True),
            _enqueue_log=MagicMock(),
        )
        app._run_strategy_status_email_tick = lambda: QuantApp._run_strategy_status_email_tick(app)

        with patch("okx_quant.ui_shell.claim_status_email_slot", return_value=True) as claim:
            QuantApp._run_strategy_status_email_tick(app, now=datetime(2026, 7, 18, 8, 0, 10))

        claim.assert_called_once()
        app._queue_strategy_status_email.assert_called_once_with(
            scheduled_for=datetime(2026, 7, 18, 8, 0),
            generated_at=datetime(2026, 7, 18, 8, 0, 10),
            is_test=False,
        )
        root.after.assert_called_once_with(30_000, app._run_strategy_status_email_tick)

    def test_strategy_status_scheduler_skips_already_claimed_slot(self) -> None:
        root = SimpleNamespace(after=MagicMock(return_value="next-job"))
        app = SimpleNamespace(
            root=root,
            _strategy_status_email_closing=False,
            _strategy_status_email_job=None,
            _strategy_status_email_last_check_at=datetime(2026, 7, 18, 7, 59, 50),
            _queue_strategy_status_email=MagicMock(),
            _enqueue_log=MagicMock(),
        )
        app._run_strategy_status_email_tick = lambda: QuantApp._run_strategy_status_email_tick(app)

        with patch("okx_quant.ui_shell.claim_status_email_slot", return_value=False):
            QuantApp._run_strategy_status_email_tick(app, now=datetime(2026, 7, 18, 8, 0, 10))

        app._queue_strategy_status_email.assert_not_called()

    def test_strategy_status_scheduler_logs_claim_error_and_reschedules(self) -> None:
        root = SimpleNamespace(after=MagicMock(return_value="next-job"))
        app = SimpleNamespace(
            root=root,
            _strategy_status_email_closing=False,
            _strategy_status_email_job=None,
            _strategy_status_email_last_check_at=datetime(2026, 7, 18, 7, 59, 50),
            _queue_strategy_status_email=MagicMock(),
            _enqueue_log=MagicMock(),
        )
        app._run_strategy_status_email_tick = lambda: QuantApp._run_strategy_status_email_tick(app)

        with patch("okx_quant.ui_shell.claim_status_email_slot", side_effect=PermissionError("denied")):
            QuantApp._run_strategy_status_email_tick(app, now=datetime(2026, 7, 18, 8, 0, 10))

        app._enqueue_log.assert_called_once()
        root.after.assert_called_once_with(30_000, app._run_strategy_status_email_tick)

    def test_strategy_status_scheduler_starts_without_backfilling(self) -> None:
        root = SimpleNamespace(after=MagicMock(return_value="next-job"))
        app = SimpleNamespace(root=root, _strategy_status_email_closing=True)
        app._run_strategy_status_email_tick = MagicMock()

        QuantApp._start_strategy_status_email_scheduler(app)

        self.assertIsInstance(app._strategy_status_email_last_check_at, datetime)
        self.assertFalse(app._strategy_status_email_closing)
        self.assertEqual(app._strategy_status_email_job, "next-job")
        root.after.assert_called_once_with(30_000, app._run_strategy_status_email_tick)

    def test_strategy_status_scheduler_stops_pending_callback(self) -> None:
        root = SimpleNamespace(after_cancel=MagicMock())
        app = SimpleNamespace(root=root, _strategy_status_email_job="scheduled-job")

        QuantApp._stop_strategy_status_email_scheduler(app)

        self.assertTrue(app._strategy_status_email_closing)
        self.assertIsNone(app._strategy_status_email_job)
        root.after_cancel.assert_called_once_with("scheduled-job")

    def test_app_lifecycle_wires_strategy_status_scheduler(self) -> None:
        self.assertIn("self._start_strategy_status_email_scheduler()", inspect.getsource(QuantApp.__init__))
        self.assertIn("self._stop_strategy_status_email_scheduler()", inspect.getsource(QuantApp._on_close))

    def test_rename_current_api_profile_moves_sender_override(self) -> None:
        app = SimpleNamespace(
            _credential_profiles={
                "api1": {
                    "api_key": "key",
                    "secret_key": "secret",
                    "passphrase": "pass",
                    "environment": "demo",
                }
            },
            _api_sender_email_overrides={"api1": "desk@example.com"},
            _editing_credential_profile=lambda: "api1",
            _save_credentials_now=MagicMock(),
            _save_notification_settings_now=MagicMock(),
            _apply_credentials_profile=MagicMock(),
            _enqueue_log=MagicMock(),
            _settings_window=None,
            root=object(),
        )

        with patch("okx_quant.ui.simpledialog.askstring", return_value="desk"), patch(
            "okx_quant.ui.save_credentials_profiles_snapshot"
        ) as save_snapshot:
            QuantApp._rename_current_api_profile(app)

        self.assertEqual(app._api_sender_email_overrides, {"desk": "desk@example.com"})
        self.assertIn("desk", app._credential_profiles)
        self.assertNotIn("api1", app._credential_profiles)
        app._save_notification_settings_now.assert_any_call(silent=True)
        app._apply_credentials_profile.assert_called_once_with("desk", log_change=True)
        save_snapshot.assert_called_once()

    def test_set_current_api_profile_switch_password_requires_old_password(self) -> None:
        password_snapshot = build_profile_switch_password_snapshot("old-pass")
        app = SimpleNamespace(
            _credential_profiles={
                "desk": {
                    "api_key": "k",
                    "secret_key": "s",
                    "passphrase": "p",
                    "environment": "demo",
                    **password_snapshot,
                }
            },
            _locked_credential_profiles=set(),
            _settings_window=None,
            root=object(),
            credential_profile_password_status_text=_Var(),
            _enqueue_log=MagicMock(),
            _editing_credential_profile=lambda: "desk",
            _current_credential_profile=lambda: "desk",
        )
        app._active_settings_parent = lambda: QuantApp._active_settings_parent(app)
        app._credential_profile_requires_switch_password = lambda profile_name: QuantApp._credential_profile_requires_switch_password(
            app, profile_name
        )
        app._confirm_existing_api_profile_password = lambda profile_name, action_label: QuantApp._confirm_existing_api_profile_password(
            app, profile_name, action_label=action_label
        )
        app._credential_profile_is_locked = lambda profile_name: QuantApp._credential_profile_is_locked(app, profile_name)
        app._update_current_api_profile_password_status = (
            lambda profile_name=None: QuantApp._update_current_api_profile_password_status(app, profile_name)
        )

        with patch("okx_quant.ui.simpledialog.askstring", return_value="wrong-old-pass"), patch(
            "okx_quant.ui.messagebox.showerror"
        ) as showerror, patch("okx_quant.ui.save_credentials_profiles_snapshot") as save_snapshot:
            QuantApp._set_current_api_profile_switch_password(app)

        save_snapshot.assert_not_called()
        showerror.assert_called_once()
        self.assertTrue(QuantApp._credential_profile_requires_switch_password(app, "desk"))

    def test_clear_current_api_profile_switch_password_requires_old_password_then_clears(self) -> None:
        password_snapshot = build_profile_switch_password_snapshot("old-pass")
        app = SimpleNamespace(
            _credential_profiles={
                "desk": {
                    "api_key": "k",
                    "secret_key": "s",
                    "passphrase": "p",
                    "environment": "demo",
                    **password_snapshot,
                }
            },
            _locked_credential_profiles=set(),
            _settings_window=None,
            root=object(),
            credential_profile_password_status_text=_Var(),
            _enqueue_log=MagicMock(),
            _editing_credential_profile=lambda: "desk",
            _current_credential_profile=lambda: "desk",
        )
        app._active_settings_parent = lambda: QuantApp._active_settings_parent(app)
        app._credential_profile_requires_switch_password = lambda profile_name: QuantApp._credential_profile_requires_switch_password(
            app, profile_name
        )
        app._confirm_existing_api_profile_password = lambda profile_name, action_label: QuantApp._confirm_existing_api_profile_password(
            app, profile_name, action_label=action_label
        )
        app._credential_profile_is_locked = lambda profile_name: QuantApp._credential_profile_is_locked(app, profile_name)
        app._update_current_api_profile_password_status = (
            lambda profile_name=None: QuantApp._update_current_api_profile_password_status(app, profile_name)
        )

        with patch("okx_quant.ui.simpledialog.askstring", return_value="old-pass"), patch(
            "okx_quant.ui.messagebox.askyesno", return_value=True
        ), patch("okx_quant.ui.save_credentials_profiles_snapshot") as save_snapshot:
            QuantApp._clear_current_api_profile_switch_password(app)

        save_snapshot.assert_called_once()
        self.assertFalse(QuantApp._credential_profile_requires_switch_password(app, "desk"))
        self.assertEqual(app.credential_profile_password_status_text.get(), "切换密码：未设置")
        app._enqueue_log.assert_called_once_with("已清除 API 配置 desk 的切换密码")

    def test_on_api_profile_selected_requires_password_before_switch(self) -> None:
        password_snapshot = build_profile_switch_password_snapshot("desk-pass")
        app = SimpleNamespace(
            api_profile_name=_Var("desk"),
            _loaded_credential_profile_name="api1",
            _credential_profiles={
                "api1": {"api_key": "k1", "secret_key": "s1", "passphrase": "p1", "environment": "demo"},
                "desk": {
                    "api_key": "k2",
                    "secret_key": "s2",
                    "passphrase": "p2",
                    "environment": "live",
                    **password_snapshot,
                },
            },
            _settings_window=None,
            root=object(),
            _save_credentials_now=MagicMock(),
            _apply_credentials_profile=MagicMock(),
            _environment_value_from_label=lambda _label: "demo",
            environment_label=_Var("模拟盘 demo"),
        )
        app._credential_profile_requires_switch_password = lambda profile_name: QuantApp._credential_profile_requires_switch_password(
            app, profile_name
        )
        app._active_settings_parent = lambda: QuantApp._active_settings_parent(app)
        app._confirm_credential_profile_switch = lambda profile_name: QuantApp._confirm_credential_profile_switch(app, profile_name)
        app._restore_loaded_credential_profile_selection = lambda: QuantApp._restore_loaded_credential_profile_selection(app)

        with patch("okx_quant.ui.simpledialog.askstring", return_value="wrong-pass"), patch(
            "okx_quant.ui.messagebox.showerror"
        ) as showerror:
            QuantApp._on_api_profile_selected(app)

        self.assertEqual(app.api_profile_name.get(), "api1")
        app._save_credentials_now.assert_not_called()
        app._apply_credentials_profile.assert_not_called()
        showerror.assert_called_once()

    def test_on_api_profile_selected_switches_after_correct_password(self) -> None:
        password_snapshot = build_profile_switch_password_snapshot("desk-pass")
        app = SimpleNamespace(
            api_profile_name=_Var("desk"),
            _loaded_credential_profile_name="api1",
            _credential_profiles={
                "api1": {"api_key": "k1", "secret_key": "s1", "passphrase": "p1", "environment": "demo"},
                "desk": {
                    "api_key": "k2",
                    "secret_key": "s2",
                    "passphrase": "p2",
                    "environment": "live",
                    **password_snapshot,
                },
            },
            _settings_window=None,
            root=object(),
            _save_credentials_now=MagicMock(),
            _apply_credentials_profile=MagicMock(),
            _environment_value_from_label=lambda _label: "demo",
            environment_label=_Var("模拟盘 demo"),
        )
        app._credential_profile_requires_switch_password = lambda profile_name: QuantApp._credential_profile_requires_switch_password(
            app, profile_name
        )
        app._active_settings_parent = lambda: QuantApp._active_settings_parent(app)
        app._confirm_credential_profile_switch = lambda profile_name: QuantApp._confirm_credential_profile_switch(app, profile_name)
        app._restore_loaded_credential_profile_selection = lambda: QuantApp._restore_loaded_credential_profile_selection(app)

        with patch("okx_quant.ui.simpledialog.askstring", return_value="desk-pass"):
            QuantApp._on_api_profile_selected(app)

        app._save_credentials_now.assert_called_once_with(silent=True)
        app._apply_credentials_profile.assert_called_once_with("desk", log_change=True)

    def test_load_saved_credentials_unlocks_protected_startup_profile(self) -> None:
        password_snapshot = build_profile_switch_password_snapshot("desk-pass")
        app = SimpleNamespace(
            _credential_profiles={},
            _locked_credential_profiles=set(),
            _loaded_credential_profile_name="",
            api_profile_name=_Var(""),
            api_key=_Var(),
            secret_key=_Var(),
            passphrase=_Var(),
            credential_profile_password_status_text=_Var(),
            environment_label=_Var("模拟盘 demo"),
            _default_environment_label="模拟盘 demo",
            _positions_effective_environment=None,
            _sync_credential_profile_combo=MagicMock(),
            _update_settings_summary=MagicMock(),
            _enqueue_log=MagicMock(),
            _api_sender_email_overrides={},
            _api_sender_override_watch_enabled=False,
            api_sender_email_override=_Var(),
            _settings_window=None,
            root=object(),
        )

        def _set_credentials_fields(snapshot: dict[str, str]) -> None:
            app.api_key.set(snapshot["api_key"])
            app.secret_key.set(snapshot["secret_key"])
            app.passphrase.set(snapshot["passphrase"])

        app._set_credentials_fields = _set_credentials_fields
        app._normalized_api_sender_email_overrides = lambda: QuantApp._normalized_api_sender_email_overrides(app)
        app._resolved_api_sender_email_override = (
            lambda profile_name=None: QuantApp._resolved_api_sender_email_override(app, profile_name)
        )
        app._sync_current_api_sender_email_override = (
            lambda profile_name=None: QuantApp._sync_current_api_sender_email_override(app, profile_name)
        )
        app._normalized_environment_label = lambda label, fallback=None: QuantApp._normalized_environment_label(
            app, label, fallback=fallback
        )
        app._credential_profile_environment_value = (
            lambda profile_name, fallback="": QuantApp._credential_profile_environment_value(
                app,
                profile_name,
                fallback=fallback,
            )
        )
        app._environment_label_for_profile = lambda profile_name: QuantApp._environment_label_for_profile(app, profile_name)
        app._apply_profile_environment = lambda profile_name: QuantApp._apply_profile_environment(app, profile_name)
        app._credential_profile_requires_switch_password = lambda profile_name: QuantApp._credential_profile_requires_switch_password(
            app, profile_name
        )
        app._credential_profile_is_locked = lambda profile_name: QuantApp._credential_profile_is_locked(app, profile_name)
        app._update_current_api_profile_password_status = (
            lambda profile_name=None: QuantApp._update_current_api_profile_password_status(app, profile_name)
        )
        app._startup_credential_profile_name = lambda selected_profile: QuantApp._startup_credential_profile_name(
            app, selected_profile
        )
        app._current_credential_profile = lambda: QuantApp._current_credential_profile(app)
        app._editing_credential_profile = lambda: QuantApp._editing_credential_profile(app)
        app._environment_value_from_label = lambda label: QuantApp._environment_value_from_label(app, label)
        app._current_credentials_state = lambda: QuantApp._current_credentials_state(app)
        app._apply_credentials_profile = lambda profile_name, log_change=False: QuantApp._apply_credentials_profile(
            app, profile_name, log_change=log_change
        )
        app._apply_locked_credentials_profile = lambda profile_name: QuantApp._apply_locked_credentials_profile(app, profile_name)
        app._active_settings_parent = lambda: QuantApp._active_settings_parent(app)
        app._confirm_credential_profile_switch = lambda profile_name: QuantApp._confirm_credential_profile_switch(app, profile_name)

        with patch(
            "okx_quant.ui.load_credentials_profiles_snapshot",
            return_value={
                "selected_profile": "desk",
                "profiles": {
                    "desk": {
                        "api_key": "k2",
                        "secret_key": "s2",
                        "passphrase": "p2",
                        "environment": "live",
                        **password_snapshot,
                    }
                },
            },
        ), patch("okx_quant.ui.simpledialog.askstring", return_value="desk-pass"), patch(
            "okx_quant.ui.credentials_file_path",
            return_value=Path("credentials.json"),
        ):
            QuantApp._load_saved_credentials(app)

        self.assertEqual(app.api_profile_name.get(), "desk")
        self.assertEqual(app.api_key.get(), "k2")
        self.assertEqual(app.secret_key.get(), "s2")
        self.assertEqual(app.passphrase.get(), "p2")
        self.assertEqual(app.environment_label.get(), "实盘 live")
        self.assertEqual(app.credential_profile_password_status_text.get(), "切换密码：已设置")
        self.assertEqual(app._loaded_credential_profile_name, "desk")
        self.assertNotIn("desk", app._locked_credential_profiles)

    def test_load_saved_credentials_keeps_startup_profile_locked_when_not_unlocked(self) -> None:
        password_snapshot = build_profile_switch_password_snapshot("desk-pass")
        app = SimpleNamespace(
            _credential_profiles={},
            _locked_credential_profiles=set(),
            _loaded_credential_profile_name="",
            api_profile_name=_Var(""),
            api_key=_Var("old-key"),
            secret_key=_Var("old-secret"),
            passphrase=_Var("old-pass"),
            credential_profile_password_status_text=_Var(),
            environment_label=_Var("模拟盘 demo"),
            _default_environment_label="模拟盘 demo",
            _positions_effective_environment="demo",
            _sync_credential_profile_combo=MagicMock(),
            _update_settings_summary=MagicMock(),
            _enqueue_log=MagicMock(),
            _api_sender_email_overrides={},
            _api_sender_override_watch_enabled=False,
            api_sender_email_override=_Var(),
            _settings_window=None,
            root=object(),
        )

        def _set_credentials_fields(snapshot: dict[str, str]) -> None:
            app.api_key.set(snapshot["api_key"])
            app.secret_key.set(snapshot["secret_key"])
            app.passphrase.set(snapshot["passphrase"])

        app._set_credentials_fields = _set_credentials_fields
        app._normalized_api_sender_email_overrides = lambda: QuantApp._normalized_api_sender_email_overrides(app)
        app._resolved_api_sender_email_override = (
            lambda profile_name=None: QuantApp._resolved_api_sender_email_override(app, profile_name)
        )
        app._sync_current_api_sender_email_override = (
            lambda profile_name=None: QuantApp._sync_current_api_sender_email_override(app, profile_name)
        )
        app._normalized_environment_label = lambda label, fallback=None: QuantApp._normalized_environment_label(
            app, label, fallback=fallback
        )
        app._credential_profile_environment_value = (
            lambda profile_name, fallback="": QuantApp._credential_profile_environment_value(
                app,
                profile_name,
                fallback=fallback,
            )
        )
        app._environment_label_for_profile = lambda profile_name: QuantApp._environment_label_for_profile(app, profile_name)
        app._apply_profile_environment = lambda profile_name: QuantApp._apply_profile_environment(app, profile_name)
        app._credential_profile_requires_switch_password = lambda profile_name: QuantApp._credential_profile_requires_switch_password(
            app, profile_name
        )
        app._credential_profile_is_locked = lambda profile_name: QuantApp._credential_profile_is_locked(app, profile_name)
        app._update_current_api_profile_password_status = (
            lambda profile_name=None: QuantApp._update_current_api_profile_password_status(app, profile_name)
        )
        app._startup_credential_profile_name = lambda selected_profile: QuantApp._startup_credential_profile_name(
            app, selected_profile
        )
        app._current_credential_profile = lambda: QuantApp._current_credential_profile(app)
        app._editing_credential_profile = lambda: QuantApp._editing_credential_profile(app)
        app._environment_value_from_label = lambda label: QuantApp._environment_value_from_label(app, label)
        app._current_credentials_state = lambda: QuantApp._current_credentials_state(app)
        app._apply_credentials_profile = lambda profile_name, log_change=False: QuantApp._apply_credentials_profile(
            app, profile_name, log_change=log_change
        )
        app._apply_locked_credentials_profile = lambda profile_name: QuantApp._apply_locked_credentials_profile(app, profile_name)
        app._active_settings_parent = lambda: QuantApp._active_settings_parent(app)
        app._confirm_credential_profile_switch = lambda profile_name: QuantApp._confirm_credential_profile_switch(app, profile_name)

        with patch(
            "okx_quant.ui.load_credentials_profiles_snapshot",
            return_value={
                "selected_profile": "desk",
                "profiles": {
                    "desk": {
                        "api_key": "k2",
                        "secret_key": "s2",
                        "passphrase": "p2",
                        "environment": "live",
                        **password_snapshot,
                    }
                },
            },
        ), patch("okx_quant.ui.simpledialog.askstring", return_value=None):
            QuantApp._load_saved_credentials(app)

        self.assertEqual(app.api_profile_name.get(), "desk")
        self.assertEqual(app.api_key.get(), "")
        self.assertEqual(app.secret_key.get(), "")
        self.assertEqual(app.passphrase.get(), "")
        self.assertEqual(app.environment_label.get(), "实盘 live")
        self.assertEqual(app.credential_profile_password_status_text.get(), "切换密码：已设置（未解锁）")
        self.assertEqual(app._loaded_credential_profile_name, "")
        self.assertIn("desk", app._locked_credential_profiles)
        app._enqueue_log.assert_called_once_with("启动时未解锁 API 配置：desk")


class StrategyStopCleanupTest(TestCase):
    def _make_session(self) -> SimpleNamespace:
        return SimpleNamespace(
            session_id="S01",
            strategy_id="ema_dynamic_order",
            strategy_name="EMA dynamic order long",
            symbol="ETH-USDT-SWAP",
            api_name="moni",
            status="\u505c\u6b62\u4e2d",
            stop_cleanup_in_progress=True,
            stopped_at=None,
            ended_reason="",
            engine=SimpleNamespace(is_running=False),
            config=SimpleNamespace(
                environment="demo",
                trade_inst_id="ETH-USDT-SWAP",
                inst_id="ETH-USDT-SWAP",
            ),
        )

    def _make_order(
        self,
        session: SimpleNamespace,
        *,
        role: str,
        source_kind: str = "ord",
        state: str = "live",
        filled_size: str = "0",
    ) -> SimpleNamespace:
        prefix = _session_order_prefixes(session)[0]
        client_order_id = f"{prefix}{role}041816084800001" if source_kind != "algo" else ""
        algo_client_order_id = f"{prefix}{role}041816084800001" if source_kind == "algo" else ""
        return SimpleNamespace(
            source_kind=source_kind,
            source_label="algo" if source_kind == "algo" else "\u59d4\u6258",
            inst_id="ETH-USDT-SWAP",
            side="buy",
            pos_side="long",
            client_order_id=client_order_id,
            algo_client_order_id=algo_client_order_id,
            order_id="7001",
            algo_id="9001" if source_kind == "algo" else "",
            filled_size=Decimal(filled_size),
            state=state,
            avg_price=Decimal("2500"),
            price=Decimal("2500"),
            inst_type="SWAP",
        )

    def _make_position(self, *, size: str = "1") -> SimpleNamespace:
        return SimpleNamespace(
            inst_id="ETH-USDT-SWAP",
            pos_side="long",
            position=Decimal(size),
            avg_price=Decimal("2495"),
        )

    def _make_snapshot(
        self,
        *,
        environment: str = "demo",
        pending_orders: list[SimpleNamespace] | None = None,
        order_history: list[SimpleNamespace] | None = None,
        positions: list[SimpleNamespace] | None = None,
        environment_note: str | None = None,
    ) -> SimpleNamespace:
        return SimpleNamespace(
            effective_environment=environment,
            pending_orders=list(pending_orders or []),
            order_history=list(order_history or []),
            positions=list(positions or []),
            environment_note=environment_note,
        )

    def test_mark_strategy_session_stopped_pending_audit_keeps_audit_flag(self) -> None:
        session = self._make_session()
        session.status = "运行中"
        session.runtime_status = "持仓监控中"
        session.stop_cleanup_in_progress = False
        app = SimpleNamespace(
            _remove_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _selected_session=lambda: session,
            _refresh_selected_session_details=MagicMock(),
            root=SimpleNamespace(after=lambda delay_ms, callback: callback()),
        )

        QuantApp._mark_strategy_session_stopped_pending_audit(
            app,
            session,
            ended_reason="用户手动停止",
            show_dialog=True,
        )

        self.assertEqual(session.status, "已停止")
        self.assertEqual(session.runtime_status, "已停止")
        self.assertTrue(session.stop_cleanup_in_progress)
        self.assertEqual(session.ended_reason, "用户手动停止")
        app._remove_recoverable_strategy_session.assert_called_once_with(session.session_id)
        app._upsert_session_row.assert_called_once_with(session)
        app._refresh_selected_session_details.assert_called_once_with()

    def test_session_can_be_cleared_requires_audit_finished(self) -> None:
        session = self._make_session()
        session.status = "已停止"
        session.engine = SimpleNamespace(is_running=False)
        session.stop_cleanup_in_progress = True
        self.assertFalse(QuantApp._session_can_be_cleared(session))
        session.stop_cleanup_in_progress = False
        self.assertTrue(QuantApp._session_can_be_cleared(session))

    def test_refresh_status_keeps_background_stop_audit_displayed_stopped(self) -> None:
        session = self._make_session()
        session.status = "\u505c\u6b62\u4e2d"
        session.runtime_status = "\u505c\u6b62\u4e2d"
        session.engine = SimpleNamespace(is_running=False)
        session.stop_cleanup_in_progress = True

        app = SimpleNamespace(
            sessions={session.session_id: session},
            _update_session_runtime_heartbeat_state=MagicMock(),
            _refresh_session_live_pnl_cache=MagicMock(),
            _upsert_session_row=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            status_text=_Var(),
            _refresh_trader_desk_runtime=MagicMock(),
            _refresh_running_session_summary=MagicMock(),
            _update_settings_summary=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
            _refresh_strategy_book_window=MagicMock(),
            _refresh_status=MagicMock(),
            _retry_pending_strategy_recovery=MagicMock(),
            root=SimpleNamespace(after=MagicMock()),
        )

        QuantApp._refresh_status(app)

        self.assertEqual(session.status, "\u5df2\u505c\u6b62")
        self.assertEqual(session.runtime_status, "\u5df2\u505c\u6b62")
        self.assertTrue(session.stop_cleanup_in_progress)
        self.assertIsNotNone(session.stopped_at)
        self.assertEqual(app.status_text.get(), "\u8fd0\u884c\u4e2d\u7b56\u7565\uff1a0")
        app._upsert_session_row.assert_called_once_with(session)
        app._sync_strategy_history_from_session.assert_called_once_with(session)
        app.root.after.assert_called_once_with(500, app._refresh_status)

    def test_request_stop_strategy_session_stops_immediately_before_background_audit(self) -> None:
        session = self._make_session()
        session.status = "运行中"
        session.stop_cleanup_in_progress = False
        session.engine = SimpleNamespace(is_running=True, stop=MagicMock())
        session.config.run_mode = "trade"
        credentials = SimpleNamespace(profile_name=session.api_name)

        app = SimpleNamespace(
            sessions={session.session_id: session},
            _credentials_for_profile_or_none=lambda profile_name: credentials,
            _remove_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _selected_session=lambda: session,
            _refresh_selected_session_details=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _stop_session_cleanup_worker=MagicMock(),
            _log_session_message=MagicMock(),
            root=SimpleNamespace(after=lambda delay_ms, callback: callback()),
        )

        with patch(
            "okx_quant.ui.threading.Thread",
            return_value=SimpleNamespace(start=MagicMock()),
        ) as thread_cls:
            started = QuantApp._request_stop_strategy_session(
                app,
                session.session_id,
                ended_reason="用户手动停止",
                source_label="用户手动停止",
                show_dialog=True,
            )

        self.assertTrue(started)
        self.assertEqual(session.status, "已停止")
        self.assertEqual(session.runtime_status, "已停止")
        self.assertTrue(session.stop_cleanup_in_progress)
        session.engine.stop.assert_called_once_with()
        app._upsert_session_row.assert_called_once_with(session)
        app._refresh_selected_session_details.assert_called_once_with()
        app._sync_strategy_history_from_session.assert_not_called()
        thread_cls.assert_called_once()

    def test_perform_stop_session_cleanup_collects_successful_cancel(self) -> None:
        session = self._make_session()
        entry_order = self._make_order(session, role="ent")
        initial_snapshot = self._make_snapshot(pending_orders=[entry_order])
        final_snapshot = self._make_snapshot()
        cancel_requests: list[tuple[str, SimpleNamespace]] = []

        def cancel_pending_order_request(credentials, *, environment: str, item: SimpleNamespace):
            cancel_requests.append((environment, item))
            return SimpleNamespace(s_code="0", s_msg="")

        app = SimpleNamespace(
            _load_strategy_stop_cleanup_snapshot_with_fallback=lambda session_, credentials_: initial_snapshot,
            _load_strategy_stop_cleanup_snapshot=lambda session_, credentials_, environment: final_snapshot,
            _cancel_pending_order_request=cancel_pending_order_request,
        )

        result = QuantApp._perform_stop_session_cleanup(app, session, SimpleNamespace())

        self.assertEqual(cancel_requests, [("demo", entry_order)])
        self.assertEqual(len(result.cancel_requested_summaries), 1)
        self.assertFalse(result.cancel_failed_summaries)
        self.assertFalse(result.remaining_pending_summaries)
        self.assertFalse(result.needs_manual_review)
        self.assertEqual(result.final_reason, "\u7528\u6237\u624b\u52a8\u505c\u6b62")

    def test_perform_stop_session_cleanup_uses_light_follow_up_checks(self) -> None:
        session = self._make_session()
        session.engine = SimpleNamespace(is_running=True, wait_stopped=MagicMock(return_value=True))
        entry_order = self._make_order(session, role="ent")
        initial_snapshot = self._make_snapshot(pending_orders=[entry_order])
        final_snapshot = self._make_snapshot()
        pending_checks: list[str] = []
        credentials = SimpleNamespace()

        app = SimpleNamespace(
            _load_strategy_stop_cleanup_snapshot_with_fallback=lambda session_, credentials_: initial_snapshot,
            _load_strategy_stop_cleanup_snapshot=MagicMock(return_value=final_snapshot),
            _load_strategy_stop_cleanup_pending_orders=lambda session_, credentials, *, environment: pending_checks.append(environment) or [],
            _cancel_pending_order_request=lambda credentials, *, environment, item: SimpleNamespace(s_code="0", s_msg=""),
        )

        with patch("okx_quant.ui.threading.Event", return_value=_FastEvent()):
            result = QuantApp._perform_stop_session_cleanup(app, session, credentials)

        self.assertFalse(result.needs_manual_review)
        self.assertEqual(pending_checks, ["demo"])
        session.engine.wait_stopped.assert_called_once_with(timeout=1.0)
        app._load_strategy_stop_cleanup_snapshot.assert_called_once_with(session, credentials, "demo")

    def test_load_strategy_stop_cleanup_snapshot_limits_requests_to_trade_inst_type(self) -> None:
        session = self._make_session()
        session.config.tp_sl_mode = "local_trade"
        session.config.trader_virtual_stop_loss = False
        session.config.trade_inst_id = "ETH-USDT-SWAP"
        credentials = SimpleNamespace()
        client = SimpleNamespace(
            get_pending_orders=MagicMock(return_value=[]),
            get_order_history=MagicMock(return_value=[]),
            get_positions=MagicMock(return_value=[]),
        )
        app = SimpleNamespace(client=client)

        QuantApp._load_strategy_stop_cleanup_snapshot(app, session, credentials, "demo")

        client.get_pending_orders.assert_called_once_with(
            credentials,
            environment="demo",
            inst_types=("SWAP",),
            limit=60,
            include_algo=False,
        )
        client.get_order_history.assert_called_once_with(
            credentials,
            environment="demo",
            inst_types=("SWAP",),
            limit=80,
            include_algo=False,
        )
        client.get_positions.assert_called_once_with(credentials, environment="demo", inst_type="SWAP")

    def test_load_strategy_stop_cleanup_pending_orders_keeps_algo_scan_for_exchange_tp_sl(self) -> None:
        session = self._make_session()
        session.config.tp_sl_mode = "exchange"
        session.config.trader_virtual_stop_loss = False
        session.config.trade_inst_id = "DOGE-USDT-SWAP"
        credentials = SimpleNamespace()
        client = SimpleNamespace(get_pending_orders=MagicMock(return_value=[]))
        app = SimpleNamespace(client=client)

        QuantApp._load_strategy_stop_cleanup_pending_orders(app, session, credentials, environment="demo")

        client.get_pending_orders.assert_called_once_with(
            credentials,
            environment="demo",
            inst_types=("SWAP",),
            limit=60,
            include_algo=True,
        )

    def test_perform_stop_session_cleanup_flags_failed_cancel_for_manual_review(self) -> None:
        session = self._make_session()
        entry_order = self._make_order(session, role="ent")
        initial_snapshot = self._make_snapshot(pending_orders=[entry_order])
        final_snapshot = self._make_snapshot(pending_orders=[entry_order])

        def cancel_pending_order_request(credentials, *, environment: str, item: SimpleNamespace):
            raise RuntimeError("The read operation timed out")

        app = SimpleNamespace(
            _load_strategy_stop_cleanup_snapshot_with_fallback=lambda session_, credentials_: initial_snapshot,
            _load_strategy_stop_cleanup_snapshot=lambda session_, credentials_, environment: final_snapshot,
            _cancel_pending_order_request=cancel_pending_order_request,
        )

        with patch("okx_quant.ui.threading.Event", return_value=_FastEvent()):
            result = QuantApp._perform_stop_session_cleanup(app, session, SimpleNamespace())

        self.assertFalse(result.cancel_requested_summaries)
        self.assertEqual(len(result.cancel_failed_summaries), 1)
        self.assertEqual(len(result.remaining_pending_summaries), 1)
        self.assertTrue(result.needs_manual_review)
        self.assertIn("\u64a4\u5355\u672a\u5b8c\u5168\u786e\u8ba4", result.final_reason)

    def test_perform_stop_session_cleanup_flags_filled_order_with_open_position(self) -> None:
        session = self._make_session()
        filled_order = self._make_order(session, role="ent", state="filled", filled_size="1")
        open_position = self._make_position()
        initial_snapshot = self._make_snapshot()
        final_snapshot = self._make_snapshot(order_history=[filled_order], positions=[open_position])

        app = SimpleNamespace(
            _load_strategy_stop_cleanup_snapshot_with_fallback=lambda session_, credentials_: initial_snapshot,
            _load_strategy_stop_cleanup_snapshot=lambda session_, credentials_, environment: final_snapshot,
            _cancel_pending_order_request=lambda credentials, *, environment, item: None,
        )

        result = QuantApp._perform_stop_session_cleanup(app, session, SimpleNamespace())

        self.assertFalse(result.cancel_requested_summaries)
        self.assertEqual(len(result.filled_order_summaries), 1)
        self.assertEqual(len(result.open_position_summaries), 1)
        self.assertTrue(result.needs_manual_review)
        self.assertIn("\u68c0\u6d4b\u5230\u5df2\u6210\u4ea4\u4ed3\u4f4d", result.final_reason)

    def test_perform_stop_session_cleanup_ignores_opposite_direction_position(self) -> None:
        session = self._make_session()
        session.config.signal_mode = "long_only"
        filled_order = self._make_order(session, role="ent", state="filled", filled_size="1")
        opposite_position = self._make_position()
        opposite_position.pos_side = "short"
        initial_snapshot = self._make_snapshot()
        final_snapshot = self._make_snapshot(order_history=[filled_order], positions=[opposite_position])

        app = SimpleNamespace(
            _load_strategy_stop_cleanup_snapshot_with_fallback=lambda session_, credentials_: initial_snapshot,
            _load_strategy_stop_cleanup_snapshot=lambda session_, credentials_, environment: final_snapshot,
            _cancel_pending_order_request=lambda credentials, *, environment, item: None,
        )

        result = QuantApp._perform_stop_session_cleanup(app, session, SimpleNamespace())

        self.assertFalse(result.open_position_summaries)
        self.assertEqual(len(result.ignored_opposite_position_summaries), 1)
        self.assertFalse(result.needs_manual_review)
        self.assertEqual(result.final_reason, "用户手动停止")

    def test_apply_stop_session_cleanup_result_warns_for_manual_review(self) -> None:
        session = self._make_session()
        log_messages: list[str] = []
        scheduled_callbacks: list[object] = []

        def record_after(delay_ms: int, callback) -> None:
            self.assertEqual(delay_ms, 0)
            scheduled_callbacks.append(callback)

        app = SimpleNamespace(
            sessions={session.session_id: session},
            _remove_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _log_session_message=lambda session_, message: log_messages.append(message),
            _current_credential_profile=lambda: "moni",
            refresh_positions=MagicMock(),
            refresh_order_views=MagicMock(),
            root=SimpleNamespace(after=record_after),
        )
        result = StrategyStopCleanupResult(
            session_id=session.session_id,
            effective_environment="demo",
            cancel_failed_summaries=("entry cancel timeout",),
            remaining_pending_summaries=("entry still pending",),
            filled_order_summaries=("filled entry",),
            open_position_summaries=("ETH-USDT-SWAP [long] | size=1",),
            needs_manual_review=True,
            final_reason="\u7528\u6237\u624b\u52a8\u505c\u6b62\uff08\u68c0\u6d4b\u5230\u5df2\u6210\u4ea4\u4ed3\u4f4d\uff0c\u9700\u4eba\u5de5\u5224\u65ad\uff09",
        )

        events: list[str] = []
        with patch("okx_quant.ui.messagebox.showwarning") as showwarning, patch(
            "okx_quant.ui.messagebox.showinfo"
        ) as showinfo:
            showwarning.side_effect = lambda *args, **kwargs: events.append("warning")
            QuantApp._apply_stop_session_cleanup_result(app, result)

        self.assertEqual(session.status, "\u5df2\u505c\u6b62")
        self.assertFalse(session.stop_cleanup_in_progress)
        self.assertEqual(session.ended_reason, result.final_reason)
        self.assertTrue(any("\u68c0\u6d4b\u5230\u5df2\u6210\u4ea4\u59d4\u6258" in message for message in log_messages))
        self.assertTrue(any("\u68c0\u6d4b\u5230\u4ecd\u6709\u4ed3\u4f4d" in message for message in log_messages))
        showwarning.assert_called_once()
        showinfo.assert_not_called()
        self.assertEqual(events, ["warning"])
        self.assertEqual(len(scheduled_callbacks), 1)
        app.refresh_positions.assert_not_called()
        app.refresh_order_views.assert_not_called()
        scheduled_callbacks[0]()
        app.refresh_positions.assert_called_once()
        app.refresh_order_views.assert_called_once()

    def test_apply_stop_session_cleanup_result_shows_info_when_clean(self) -> None:
        session = self._make_session()
        log_messages: list[str] = []
        scheduled_callbacks: list[object] = []

        def record_after(delay_ms: int, callback) -> None:
            self.assertEqual(delay_ms, 0)
            scheduled_callbacks.append(callback)

        app = SimpleNamespace(
            sessions={session.session_id: session},
            _remove_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _log_session_message=lambda session_, message: log_messages.append(message),
            _current_credential_profile=lambda: "moni",
            refresh_positions=MagicMock(),
            refresh_order_views=MagicMock(),
            root=SimpleNamespace(after=record_after),
        )
        result = StrategyStopCleanupResult(
            session_id=session.session_id,
            effective_environment="demo",
            cancel_requested_summaries=("entry cancel accepted",),
            needs_manual_review=False,
            final_reason="\u7528\u6237\u624b\u52a8\u505c\u6b62",
        )

        events: list[str] = []
        with patch("okx_quant.ui.messagebox.showwarning") as showwarning, patch(
            "okx_quant.ui.messagebox.showinfo"
        ) as showinfo:
            showinfo.side_effect = lambda *args, **kwargs: events.append("info")
            QuantApp._apply_stop_session_cleanup_result(app, result)

        self.assertEqual(session.status, "\u5df2\u505c\u6b62")
        self.assertFalse(session.stop_cleanup_in_progress)
        self.assertTrue(any("\u5df2\u63d0\u4ea4\u64a4\u5355 1 \u6761" in message for message in log_messages))
        showwarning.assert_not_called()
        showinfo.assert_called_once()
        self.assertEqual(events, ["info"])
        self.assertEqual(len(scheduled_callbacks), 1)
        app.refresh_positions.assert_not_called()
        app.refresh_order_views.assert_not_called()
        scheduled_callbacks[0]()
        app.refresh_positions.assert_called_once()
        app.refresh_order_views.assert_called_once()

    def test_apply_stop_session_cleanup_result_suppresses_dialog_when_requested(self) -> None:
        session = self._make_session()
        session.stop_result_show_dialog = False
        scheduled_callbacks: list[object] = []

        def record_after(delay_ms: int, callback) -> None:
            self.assertEqual(delay_ms, 0)
            scheduled_callbacks.append(callback)

        app = SimpleNamespace(
            sessions={session.session_id: session},
            _remove_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _log_session_message=MagicMock(),
            _current_credential_profile=lambda: "moni",
            refresh_positions=MagicMock(),
            refresh_order_views=MagicMock(),
            root=SimpleNamespace(after=record_after),
        )
        result = StrategyStopCleanupResult(
            session_id=session.session_id,
            effective_environment="demo",
            cancel_requested_summaries=("entry cancel accepted",),
            needs_manual_review=False,
            final_reason="\u7528\u6237\u624b\u52a8\u505c\u6b62",
        )

        with patch("okx_quant.ui.messagebox.showwarning") as showwarning, patch(
            "okx_quant.ui.messagebox.showinfo"
        ) as showinfo:
            QuantApp._apply_stop_session_cleanup_result(app, result)

        showwarning.assert_not_called()
        showinfo.assert_not_called()
        self.assertTrue(session.stop_result_show_dialog)
        self.assertEqual(len(scheduled_callbacks), 1)
        app.refresh_positions.assert_not_called()
        app.refresh_order_views.assert_not_called()
        scheduled_callbacks[0]()
        app.refresh_positions.assert_called_once()
        app.refresh_order_views.assert_called_once()

    def test_apply_stop_session_cleanup_error_suppresses_dialog_when_requested(self) -> None:
        session = self._make_session()
        session.stop_result_show_dialog = False
        app = SimpleNamespace(
            sessions={session.session_id: session},
            _remove_recoverable_strategy_session=MagicMock(),
            _upsert_session_row=MagicMock(),
            _refresh_selected_session_details=MagicMock(),
            _sync_strategy_history_from_session=MagicMock(),
            _log_session_message=MagicMock(),
        )

        with patch("okx_quant.ui.messagebox.showwarning") as showwarning:
            QuantApp._apply_stop_session_cleanup_error(app, session.session_id, "HTTP 500")

        showwarning.assert_not_called()
        self.assertTrue(session.stop_result_show_dialog)


class StrategyParameterDraftRestoreTest(TestCase):
    def _make_parameter_stub(self) -> SimpleNamespace:
        app = SimpleNamespace(
            _strategy_parameter_drafts={"launcher": {}},
            _strategy_parameter_scope="launcher",
            bar=_Var(""),
            signal_mode_label=_Var(""),
            ema_type=_Var(""),
            ema_period=_Var(""),
            trend_ema_type=_Var(""),
            trend_ema_period=_Var(""),
            big_ema_period=_Var(""),
            atr_period=_Var(""),
            stop_atr=_Var(""),
            take_atr=_Var(""),
            entry_reference_ema_type=_Var(""),
            entry_reference_ema_period=_Var(""),
            mtf_filter_bar=_Var(""),
            mtf_filter_fast_ema_period=_Var(""),
            mtf_filter_slow_ema_period=_Var(""),
            mtf_reversal_mode_label=_Var(""),
            take_profit_mode_label=_Var(""),
            max_entries_per_trend=_Var(""),
            ema55_slope_exit_enabled=_Var(False),
            ema55_slope_lock_profit_enabled=_Var(False),
            dynamic_two_r_break_even=_Var(False),
            dynamic_break_even_trigger_r=_Var(""),
            ema55_slope_lock_profit_trigger_r=_Var(""),
            ema55_slope_negative_entry_bars=_Var(""),
            dynamic_first_lock_r=_Var(""),
            dynamic_trailing_step_r=_Var(""),
            dynamic_protection_rules_json=_Var(""),
            dynamic_fee_offset_enabled=_Var(False),
            daily_filter_enabled=_Var(False),
            daily_filter_boundary_label=_Var(""),
            daily_filter_mode_label=_Var(""),
            daily_filter_scope_label=_Var(""),
            daily_filter_ma_type=_Var(""),
            daily_filter_period=_Var(""),
            trend_ema_slope_filter_enabled=_Var(False),
            trend_ema_slope_filter_min_ratio=_Var(""),
            atr_percentile_filter_max=_Var(""),
            body_retest_breakdown_atr_multiplier=_Var(""),
            body_retest_retest_atr_multiplier=_Var(""),
            body_retest_stop_buffer_atr_multiplier=_Var(""),
            body_retest_body_atr_limit=_Var(""),
            body_retest_watch_bars=_Var(""),
            time_stop_break_even_enabled=_Var(False),
            time_stop_break_even_bars=_Var(""),
            trend_ema_close_exit_after_trigger_r_enabled=_Var(False),
            trend_ema_close_exit_after_trigger_r=_Var(""),
            startup_chase_current_signal=_Var(False),
            startup_chase_window_seconds=_Var(""),
        )
        app._strategy_parameter_scope_drafts = lambda: QuantApp._strategy_parameter_scope_drafts(app)
        app._strategy_parameter_bindings = lambda: QuantApp._strategy_parameter_bindings(app)
        app._apply_strategy_parameter_fixed_values = lambda strategy_id, definition=None: QuantApp._apply_strategy_parameter_fixed_values(
            app,
            strategy_id,
            definition=definition,
        )
        return app

    def test_restore_strategy_parameter_draft_applies_fixed_ema5_8_values(self) -> None:
        app = self._make_parameter_stub()

        QuantApp._restore_strategy_parameter_draft(app, STRATEGY_EMA5_EMA8_ID)

        self.assertEqual(app.bar.get(), "4H")
        self.assertEqual(app.ema_period.get(), 5)
        self.assertEqual(app.trend_ema_period.get(), 8)
        self.assertEqual(app.big_ema_period.get(), 233)

    def test_restore_strategy_parameter_draft_prefers_saved_cross_values(self) -> None:
        app = self._make_parameter_stub()
        app._strategy_parameter_drafts["launcher"][STRATEGY_EMA_BREAKOUT_LONG_ID] = {
            "bar": "1H",
            "ema_period": "34",
            "trend_ema_period": "89",
            "big_ema_period": "233",
            "atr_period": "14",
        }

        QuantApp._restore_strategy_parameter_draft(app, STRATEGY_EMA_BREAKOUT_LONG_ID)

        self.assertEqual(app.bar.get(), "1H")
        self.assertEqual(app.ema_period.get(), "34")
        self.assertEqual(app.trend_ema_period.get(), "89")
        self.assertEqual(app.atr_period.get(), "14")

    def test_restore_strategy_parameter_draft_applies_multi_timeframe_defaults(self) -> None:
        app = self._make_parameter_stub()

        QuantApp._restore_strategy_parameter_draft(app, STRATEGY_DYNAMIC_MTF_LONG_ID)

        self.assertEqual(app.signal_mode_label.get(), "只做多")
        self.assertEqual(app.mtf_filter_bar.get(), "1H")
        self.assertEqual(app.mtf_filter_fast_ema_period.get(), 21)
        self.assertEqual(app.mtf_filter_slow_ema_period.get(), 55)
        self.assertEqual(app.mtf_reversal_mode_label.get(), "只过滤新开仓")

    def test_restore_strategy_parameter_draft_exposes_dynamic_long_slope_filter_defaults(self) -> None:
        app = self._make_parameter_stub()

        QuantApp._restore_strategy_parameter_draft(app, STRATEGY_DYNAMIC_LONG_ID)

        self.assertTrue(app.trend_ema_slope_filter_enabled.get())
        self.assertEqual(app.trend_ema_slope_filter_min_ratio.get(), "0")

    def test_restore_strategy_parameter_draft_uses_slope_strategy_schema_defaults(self) -> None:
        app = self._make_parameter_stub()

        QuantApp._restore_strategy_parameter_draft(app, STRATEGY_EMA55_SLOPE_SHORT_ID)

        self.assertEqual(app.bar.get(), "1H")
        self.assertEqual(app.atr_period.get(), 14)
        self.assertEqual(app.stop_atr.get(), "2")
        self.assertEqual(app.take_atr.get(), "4")
        self.assertTrue(app.dynamic_two_r_break_even.get())
        self.assertTrue(app.dynamic_fee_offset_enabled.get())
        self.assertFalse(app.time_stop_break_even_enabled.get())
        self.assertEqual(app.time_stop_break_even_bars.get(), 0)
        self.assertEqual(app.trend_ema_slope_filter_min_ratio.get(), "-0.0005")

    def test_restore_strategy_parameter_draft_exposes_btc_slope_short_defaults(self) -> None:
        app = self._make_parameter_stub()

        QuantApp._restore_strategy_parameter_draft(app, STRATEGY_BTC_EMA55_SLOPE_SHORT_ID)

        self.assertEqual(app.bar.get(), "1H")
        self.assertTrue(app.ema55_slope_exit_enabled.get())
        self.assertTrue(app.ema55_slope_lock_profit_enabled.get())
        self.assertEqual(app.ema55_slope_lock_profit_trigger_r.get(), 5)
        self.assertEqual(app.ema55_slope_negative_entry_bars.get(), 1)
        self.assertEqual(app.trend_ema_slope_filter_min_ratio.get(), "-0.0005")

    def test_xzzb_launcher_repairs_generic_confirmation_default_to_daily(self) -> None:
        resolved = QuantApp._resolve_xzzb_launcher_timeframes(
            "BTC-USDT-SWAP", "1H", "1H", normalize_primary=True,
        )

        self.assertEqual(resolved, ("1H", "1D"))
        self.assertEqual(backtest_confirmation_bar(*resolved), "1D")

    def test_xzzb_launcher_uses_symbol_preset_for_unsupported_old_primary_bar(self) -> None:
        self.assertEqual(
            QuantApp._resolve_xzzb_launcher_timeframes(
                "XAU-USDT-SWAP", "15m", "1H", normalize_primary=True,
            ),
            ("4H", "1D"),
        )
        self.assertEqual(
            QuantApp._resolve_xzzb_launcher_timeframes(
                "OTHER-USDT-SWAP", "3m", "1H", normalize_primary=True,
            ),
            ("1D", "1W"),
        )

    def test_xzzb_launcher_preserves_valid_confirmation_and_repairs_daily_self_filter(self) -> None:
        self.assertEqual(
            QuantApp._resolve_xzzb_launcher_timeframes("BTC-USDT-SWAP", "4H", "1W"),
            ("4H", "1W"),
        )
        self.assertEqual(
            QuantApp._resolve_xzzb_launcher_timeframes("BTC-USDT-SWAP", "1D", "1D"),
            ("1D", "1W"),
        )

    def test_xzzb_launcher_rejects_unsupported_primary_bar_before_session_start(self) -> None:
        with self.assertRaisesRegex(ValueError, "实盘周期仅支持 1H、4H、1D"):
            QuantApp._resolve_xzzb_launcher_timeframes("BTC-USDT-SWAP", "5m", "1D")

    def test_xzzb_collect_inputs_repairs_confirmation_and_forces_net_strategy_config(self) -> None:
        from okx_quant.strategy_catalog import get_strategy_definition

        app = SimpleNamespace()
        values = {
            "api_key": "key", "secret_key": "secret", "passphrase": "pass",
            "symbol": "BTC-USDT-SWAP", "local_tp_sl_symbol": "",
            "tp_sl_mode_label": "OKX 托管（仅同标的永续）", "run_mode_label": "交易并下单",
            "entry_side_mode_label": "跟随信号", "signal_mode_label": "双向",
            "risk_amount": "100", "order_size": "0", "max_entries_per_trend": "0",
            "mtf_filter_bar": "1H", "bar": "1H", "atr_period": "14",
            "trade_mode_label": "全仓 cross", "position_mode_label": "双向持仓 long/short",
            "environment_label": "模拟盘 demo", "trigger_type_label": "标记价格 mark",
            "take_profit_mode_label": "动态止盈", "ema_type": "EMA", "ema_period": "21",
            "trend_ema_type": "EMA", "trend_ema_period": "55", "big_ema_period": "233",
            "entry_reference_ema_type": "EMA", "entry_reference_ema_period": "0",
            "daily_filter_enabled": False, "daily_filter_boundary_label": "Exchange 1D",
            "daily_filter_mode_label": "Disabled", "daily_filter_scope_label": "Both",
            "daily_filter_ma_type": "EMA", "daily_filter_period": "5",
            "reentry_confirmation_enabled": False, "reentry_confirmation_min_sequence": "0",
            "reentry_confirmation_ma_type": "EMA", "reentry_confirmation_ma_period": "21",
            "startup_chase_window_seconds": "0", "startup_chase_current_signal": False,
            "trend_ema_slope_filter_enabled": True, "trend_ema_slope_filter_min_ratio": "0",
            "ema55_slope_exit_enabled": True, "ema55_slope_lock_profit_enabled": False,
            "ema55_slope_negative_entry_bars": "1", "atr_percentile_filter_max": "0",
            "body_retest_breakdown_atr_multiplier": "0.2", "body_retest_retest_atr_multiplier": "0.3",
            "body_retest_stop_buffer_atr_multiplier": "0.3", "body_retest_body_atr_limit": "1.0",
            "body_retest_watch_bars": "6", "time_stop_break_even_enabled": False,
            "time_stop_break_even_bars": "0", "trend_ema_close_exit_after_trigger_r_enabled": False,
            "trend_ema_close_exit_after_trigger_r": "5", "poll_seconds": "5",
        }
        for name, value in values.items():
            setattr(app, name, _Var(value))
        app._resolve_strategy_parameter_value = lambda _strategy_id, _key, current: current
        app._parse_positive_int = lambda raw, _field: int(raw or 1)
        app._parse_nonnegative_int = lambda raw, _field: int(raw or 0)
        app._parse_optional_positive_decimal = lambda raw, _field: Decimal(raw) if raw else None
        app._parse_optional_nonnegative_decimal_input = lambda raw, _field: Decimal(raw) if raw else None
        app._parse_positive_decimal = lambda raw, _field: Decimal(raw)
        app._collect_notification_config = lambda **_kwargs: SimpleNamespace(enabled=False, notify_signals=False)
        app._current_credential_profile = lambda: "moni"

        _, config = QuantApp._collect_inputs(app, get_strategy_definition(STRATEGY_XZZB_WEEKLY_B_ID))

        self.assertEqual((config.bar, config.mtf_filter_bar), ("1H", "1D"))
        self.assertEqual(config.position_mode, "net")
        self.assertEqual(config.atr_period, 14)


class StrategySymbolDefaultsUiSyncTest(TestCase):
    def test_apply_symbol_specific_defaults_serializes_dynamic_protection_rules_json(self) -> None:
        app = SimpleNamespace()
        app.symbol = _Var("ETH-USDT-SWAP")
        app.dynamic_break_even_trigger_r = _Var("")
        app.ema55_slope_lock_profit_trigger_r = _Var("")
        app.dynamic_first_lock_r = _Var("")
        app.dynamic_trailing_step_r = _Var("")
        app.dynamic_protection_rules_json = _Var("")
        app.max_entries_per_trend = _Var("")
        app.dynamic_two_r_break_even = _Var(False)
        app.dynamic_fee_offset_enabled = _Var(False)
        app._selected_strategy_definition = lambda: SimpleNamespace(
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            default_signal_label="只做多",
        )
        app._strategy_parameter_bindings = lambda: {
            "dynamic_break_even_trigger_r": app.dynamic_break_even_trigger_r,
            "ema55_slope_lock_profit_trigger_r": app.ema55_slope_lock_profit_trigger_r,
            "dynamic_first_lock_r": app.dynamic_first_lock_r,
            "dynamic_trailing_step_r": app.dynamic_trailing_step_r,
            "dynamic_protection_rules": app.dynamic_protection_rules_json,
            "max_entries_per_trend": app.max_entries_per_trend,
            "dynamic_two_r_break_even": app.dynamic_two_r_break_even,
            "dynamic_fee_offset_enabled": app.dynamic_fee_offset_enabled,
        }
        app._rebuild_dynamic_protection_rule_editor = MagicMock()
        app._sync_dynamic_take_profit_controls = MagicMock()
        app._sync_daily_filter_controls = MagicMock()

        QuantApp._apply_symbol_specific_defaults_if_needed(app)

        self.assertEqual(1, app.dynamic_break_even_trigger_r.get())
        self.assertEqual(4, app.ema55_slope_lock_profit_trigger_r.get())
        self.assertEqual(1, app.dynamic_first_lock_r.get())
        self.assertEqual(1, app.dynamic_trailing_step_r.get())
        self.assertEqual(3, app.max_entries_per_trend.get())
        self.assertTrue(app.dynamic_two_r_break_even.get())
        self.assertTrue(app.dynamic_fee_offset_enabled.get())
        self.assertEqual(
            json.loads(app.dynamic_protection_rules_json.get()),
            [
                {
                    "trigger_r": 1,
                    "action": "break_even",
                    "lock_r": None,
                    "trail_mode": "none",
                    "trail_every_r": None,
                    "trail_add_r": None,
                },
                {
                    "trigger_r": 4,
                    "action": "lock_profit",
                    "lock_r": 1,
                    "trail_mode": "step",
                    "trail_every_r": 1,
                    "trail_add_r": 1,
                },
                {
                    "trigger_r": 11,
                    "action": "lock_profit",
                    "lock_r": 10,
                    "trail_mode": "step",
                    "trail_every_r": 1,
                    "trail_add_r": 1,
                },
            ],
        )
        app._rebuild_dynamic_protection_rule_editor.assert_called_once()

    def test_backtest_defaults_serialize_dynamic_protection_rules_json(self) -> None:
        app = SimpleNamespace()
        app.symbol = _Var("ETH-USDT-SWAP")
        app.dynamic_break_even_trigger_r = _Var("")
        app.ema55_slope_lock_profit_trigger_r = _Var("")
        app.dynamic_first_lock_r = _Var("")
        app.dynamic_trailing_step_r = _Var("")
        app.dynamic_protection_rules_json = _Var("")
        app.max_entries_per_trend = _Var("")
        app.dynamic_two_r_break_even = _Var(False)
        app.dynamic_fee_offset_enabled = _Var(False)
        app.backtest_profile_id = _Var("profile-1")
        app.backtest_profile_name = _Var("Profile")
        app.backtest_profile_summary = _Var("Summary")
        app.take_profit_mode_label = _Var("动态止盈")
        app.mtf_reversal_mode_label = _Var("收盘价")
        app._selected_strategy_definition = lambda: SimpleNamespace(
            strategy_id=STRATEGY_DYNAMIC_LONG_ID,
            default_signal_label="只做多",
        )
        app._strategy_parameter_bindings = lambda: {
            "dynamic_break_even_trigger_r": app.dynamic_break_even_trigger_r,
            "ema55_slope_lock_profit_trigger_r": app.ema55_slope_lock_profit_trigger_r,
            "dynamic_first_lock_r": app.dynamic_first_lock_r,
            "dynamic_trailing_step_r": app.dynamic_trailing_step_r,
            "dynamic_protection_rules": app.dynamic_protection_rules_json,
            "max_entries_per_trend": app.max_entries_per_trend,
            "dynamic_two_r_break_even": app.dynamic_two_r_break_even,
            "dynamic_fee_offset_enabled": app.dynamic_fee_offset_enabled,
        }
        app._rebuild_dynamic_protection_rule_editor = MagicMock()
        app._sync_dynamic_take_profit_controls = MagicMock()
        app._sync_ema55_slope_exit_condition_controls = MagicMock()
        app._sync_daily_filter_controls = MagicMock()
        app._refresh_profile_summary_text = MagicMock()

        BacktestWindow._apply_symbol_specific_defaults_if_needed(app, clear_profile_origin=True)

        self.assertEqual(1, app.dynamic_break_even_trigger_r.get())
        self.assertEqual(4, app.ema55_slope_lock_profit_trigger_r.get())
        self.assertEqual(1, app.dynamic_first_lock_r.get())
        self.assertEqual(1, app.dynamic_trailing_step_r.get())
        self.assertEqual(3, app.max_entries_per_trend.get())
        self.assertTrue(app.dynamic_two_r_break_even.get())
        self.assertTrue(app.dynamic_fee_offset_enabled.get())
        self.assertEqual(
            json.loads(app.dynamic_protection_rules_json.get()),
            [
                {
                    "trigger_r": 1,
                    "action": "break_even",
                    "lock_r": None,
                    "trail_mode": "none",
                    "trail_every_r": None,
                    "trail_add_r": None,
                },
                {
                    "trigger_r": 4,
                    "action": "lock_profit",
                    "lock_r": 1,
                    "trail_mode": "step",
                    "trail_every_r": 1,
                    "trail_add_r": 1,
                },
                {
                    "trigger_r": 11,
                    "action": "lock_profit",
                    "lock_r": 10,
                    "trail_mode": "step",
                    "trail_every_r": 1,
                    "trail_add_r": 1,
                },
            ],
        )
        self.assertEqual("", app.backtest_profile_id.get())
        self.assertEqual("", app.backtest_profile_name.get())
        self.assertEqual("", app.backtest_profile_summary.get())
        app._rebuild_dynamic_protection_rule_editor.assert_called_once()


class StrategyParameterFixedLabelTest(TestCase):
    def _make_label_stub(self) -> SimpleNamespace:
        return SimpleNamespace(
            _bar_label=_LabelStub("K线周期"),
            _signal_label=_LabelStub("信号方向"),
            _ema_label=_LabelStub("EMA小周期"),
            _trend_ema_label=_LabelStub("EMA中周期"),
            _big_ema_label=_LabelStub("EMA大周期"),
        )

    def test_apply_strategy_parameter_fixed_labels_marks_ema5_8_fixed_fields(self) -> None:
        app = self._make_label_stub()

        QuantApp._apply_strategy_parameter_fixed_labels(app, STRATEGY_EMA5_EMA8_ID)

        self.assertEqual(app._bar_label.text, "K线周期（本策略固定）")
        self.assertEqual(app._ema_label.text, "快线均线（本策略固定）")
        self.assertEqual(app._trend_ema_label.text, "趋势均线（本策略固定）")
        self.assertEqual(app._big_ema_label.text, "大周期均线（本策略固定）")
        self.assertEqual(app._signal_label.text, "信号方向")

    def test_apply_strategy_parameter_fixed_labels_marks_dynamic_direction_only(self) -> None:
        app = self._make_label_stub()

        QuantApp._apply_strategy_parameter_fixed_labels(app, STRATEGY_DYNAMIC_LONG_ID)

        self.assertEqual(app._signal_label.text, "信号方向（本策略固定）")
        self.assertEqual(app._bar_label.text, "K线周期")
        self.assertEqual(app._ema_label.text, "快线均线")


class PositionTakeoverEntryTsTest(TestCase):
    def test_prefers_okx_ctime_ms(self) -> None:
        pos = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("1"),
            avail_position=Decimal("1"),
            avg_price=Decimal("2319"),
            mark_price=None,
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
            raw={"cTime": "1704067200000"},
        )
        self.assertEqual(QuantApp._position_takeover_entry_ts_ms(pos), 1704067200000)

    def test_scales_seconds_to_ms(self) -> None:
        pos = OkxPosition(
            inst_id="ETH-USDT-SWAP",
            inst_type="SWAP",
            pos_side="long",
            mgn_mode="cross",
            position=Decimal("1"),
            avail_position=Decimal("1"),
            avg_price=Decimal("2319"),
            mark_price=None,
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
            raw={"cTime": "1704067200"},
        )
        self.assertEqual(QuantApp._position_takeover_entry_ts_ms(pos), 1704067200000)


class SessionTradeDetailPerformanceTest(TestCase):
    def test_size_text_uses_offline_doge_contract_value_without_sync_instrument_request(self) -> None:
        client = SimpleNamespace(get_instrument=MagicMock())
        app = SimpleNamespace(
            client=client,
            _session_trade_detail_instruments=lambda _session: {},
        )
        session = SimpleNamespace(
            config=SimpleNamespace(trade_inst_id="DOGE-USDT-SWAP", inst_id="DOGE-USDT-SWAP"),
        )
        record = SimpleNamespace(
            size=Decimal("3.17"),
            symbol="DOGE-USDT-SWAP",
            entry_price=Decimal("0.08862"),
            exit_price=None,
            direction_label="只做空",
        )

        text = QuantApp._session_trade_detail_size_text(app, session, record, instruments={})

        self.assertEqual(text, "-3170 DOGE")
        client.get_instrument.assert_not_called()
