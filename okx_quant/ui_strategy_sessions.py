from __future__ import annotations

import json
import re
import time
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
import threading
from tkinter import Canvas, StringVar, TclError, Toplevel, ttk

from okx_quant.strategy_runtime_registry import (
    get_strategy_runtime_profile,
    strategy_entry_reference_period_caption,
    strategy_preferred_direction,
)
from okx_quant.strategy_catalog import (
    STRATEGY_XZZB_WEEKLY_B_ID,
    STRATEGY_DEFINITIONS,
    StrategyDefinition,
    get_strategy_definition,
    is_ema55_slope_short_strategy,
    is_triple_ema_strategy,
    supports_startup_chase_current_signal,
)
from okx_quant.models import (
    StrategyConfig,
    describe_dynamic_protection_rules,
    dynamic_protection_rules_to_payload,
    normalize_dynamic_protection_rules,
)
from okx_quant.client_order_id import with_custom_order_id_prefix
from okx_quant.duration_input import format_duration_cn_compact
from okx_quant.pricing import format_decimal
from okx_quant.strategy_parameters import (
    iter_strategy_parameter_keys,
    normalize_signal_mode_value,
    strategy_fixed_value,
    strategy_uses_parameter,
)
from okx_quant.strategy_symbol_defaults import get_strategy_symbol_parameter_defaults
from okx_quant.strategy_ui_schema import (
    strategy_forces_follow_signal,
    strategy_forces_local_trade,
    strategy_parameter_default_for_scope,
    strategy_ui_extra_defaults,
    strategy_ui_fixed_extra_value,
)
from okx_quant.app_meta import APP_DISTRIBUTION
from okx_quant.strategy_status_email import (
    StrategyStatusEmailRow,
    build_strategy_status_email,
    claim_status_email_slot,
    latest_due_status_email_slot,
)
from okx_quant.semi_auto_desk import (
    SemiAutoDeskSnapshot,
    SemiAutoPoolRecord,
    SemiAutoTaskRecord,
    load_semi_auto_desk_snapshot,
    save_semi_auto_desk_snapshot,
)
from okx_quant.semi_auto_desk_ui import build_semi_auto_pool_replay_time_markers
from okx_quant.strategy_live_chart import (
    DEFAULT_STRATEGY_LIVE_CHART_CANDLE_LIMIT,
    build_strategy_live_chart_snapshot,
    render_strategy_live_chart,
)
from okx_quant.stop_execution import assess_stop_execution
from okx_quant.engine import (
    _dynamic_next_trigger_price_text,
    _infer_dynamic_next_trigger_r_from_stop,
    _live_ema55_slope_dynamic_fee_offset_enabled,
)
from okx_quant.daily_trade_report import (
    daily_trade_from_position_history,
    daily_trade_from_strategy_ledger,
    format_report_decimal,
    format_report_pnl_with_r,
)

_SESSION_RUNTIME_HEARTBEAT_PREFIX = "__qqokx_runtime_heartbeat__|"
_SESSION_RUNTIME_HEARTBEAT_TIMEOUT_POLLS = 6
_SESSION_RUNTIME_HEARTBEAT_TIMEOUT_MIN_SECONDS = 180.0


class UiStrategySessionsMixin:
    def open_semi_auto_strategy_library(self, pool_id: str, mode: str) -> None:
        pool = QuantApp._semi_auto_pool_by_id(self, pool_id)
        if pool is None:
            messagebox.showerror("打开策略库失败", "请先选择有效的操盘组合。", parent=self.root)
            return
        normalized_mode = str(mode or "").strip()
        if normalized_mode not in {"wait_one", "evaluate_once"}:
            raise ValueError("半自动任务模式无效。")

        def _on_confirm(record: StrategyTemplateRecord) -> None:
            payload = _build_strategy_template_payload_from_record(record)
            task = self.add_semi_auto_task(pool.pool_id, payload, normalized_mode)
            window = getattr(self, "_semi_auto_desk_window", None)
            if window is not None:
                window.refresh()
            self._enqueue_log(
                f"[半自动操盘台] 已从策略库加入一次性任务 {getattr(task, 'task_id', '')} | "
                f"{record.strategy_name} | {record.symbol}"
            )

        SemiAutoStrategyLibraryDialog(
            self.root,
            definitions=self.semi_auto_strategy_definitions(),
            initial_api_name=pool.api_name,
            parameter_defaults_provider=self.semi_auto_strategy_parameter_defaults,
            template_builder=self.build_semi_auto_strategy_template,
            on_confirm=_on_confirm,
        )

    def semi_auto_strategy_definitions(self) -> tuple[StrategyDefinition, ...]:
        return STRATEGY_DEFINITIONS

    def semi_auto_strategy_parameter_defaults(self, strategy_id: str) -> dict[str, object]:
        definition = QuantApp._semi_auto_strategy_definition(self, strategy_id)
        defaults = {
            key: strategy_parameter_default_for_scope(definition.strategy_id, key, "launcher")
            for key in iter_strategy_parameter_keys(definition.strategy_id)
        }
        defaults.update(strategy_ui_extra_defaults(definition.strategy_id, "launcher"))
        defaults.setdefault("risk_amount", "10")
        defaults.setdefault("order_size", "1")
        for key in iter_strategy_parameter_keys(definition.strategy_id):
            fixed_value = strategy_fixed_value(definition.strategy_id, key)
            if fixed_value is not None:
                defaults[key] = fixed_value
        for key in ("risk_amount", "order_size"):
            fixed_value = strategy_ui_fixed_extra_value(definition.strategy_id, key, "launcher")
            if fixed_value is not None:
                defaults[key] = fixed_value
        defaults.setdefault("symbol", "")
        return defaults

    def build_semi_auto_strategy_template(
        self,
        strategy_id: str,
        parameter_values: dict[str, object],
        api_name: str,
    ) -> StrategyTemplateRecord:
        definition = QuantApp._semi_auto_strategy_definition(self, strategy_id)
        config = QuantApp._build_strategy_config_from_isolated_values(self, definition, parameter_values)
        return StrategyTemplateRecord(
            strategy_id=definition.strategy_id,
            strategy_name=definition.name,
            api_name=str(api_name or "").strip(),
            direction_label=_strategy_template_direction_label(
                definition.strategy_id,
                config,
                fallback=definition.default_signal_label,
            ),
            run_mode_label="交易并下单",
            symbol=(config.trade_inst_id or config.inst_id).strip().upper(),
            config=config,
        )

    def _semi_auto_strategy_definition(self, strategy_id: str) -> StrategyDefinition:
        try:
            definition = get_strategy_definition(str(strategy_id or "").strip())
        except KeyError as exc:
            raise ValueError(f"未知策略：{strategy_id}") from exc
        if definition not in STRATEGY_DEFINITIONS:
            raise ValueError(f"{definition.name} 暂不支持半自动实盘任务。")
        return definition

    def _build_strategy_config_from_isolated_values(
        self,
        definition: StrategyDefinition,
        parameter_values: dict[str, object],
    ) -> StrategyConfig:
        if not isinstance(parameter_values, dict):
            raise ValueError("策略参数必须是有效对象。")
        values = QuantApp.semi_auto_strategy_parameter_defaults(self, definition.strategy_id)
        values.update(parameter_values)
        symbol = str(values.get("symbol") or "").strip().upper()
        if not symbol:
            raise ValueError("请选择交易标的。")
        base_config = StrategyConfig(
            inst_id=symbol,
            bar="1H",
            ema_period=21,
            atr_period=10,
            atr_stop_multiplier=(
                Decimal("0")
                if definition.strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
                else Decimal("2")
            ),
            atr_take_multiplier=(
                Decimal("0")
                if definition.strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
                else Decimal("4")
            ),
            order_size=Decimal("0"),
            trade_mode="cross",
            signal_mode="both",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            strategy_id=definition.strategy_id,
            trade_inst_id=symbol,
            run_mode="trade",
            take_profit_mode=(
                "fixed"
                if definition.strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
                else "dynamic"
            ),
        )
        snapshot = _serialize_strategy_config_snapshot(base_config)
        config_field_names = {item.name for item in dataclass_fields(StrategyConfig)}
        snapshot.update({key: value for key, value in values.items() if key in config_field_names})
        snapshot.update(
            {
                "inst_id": symbol,
                "trade_inst_id": symbol,
                "strategy_id": definition.strategy_id,
                "run_mode": "trade",
            }
        )
        for key in iter_strategy_parameter_keys(definition.strategy_id):
            fixed_value = strategy_fixed_value(definition.strategy_id, key)
            if fixed_value is not None:
                snapshot[key] = fixed_value
        for key in ("risk_amount", "order_size"):
            fixed_value = strategy_ui_fixed_extra_value(definition.strategy_id, key, "launcher")
            if fixed_value is not None:
                snapshot[key] = fixed_value
        if strategy_forces_local_trade(definition.strategy_id):
            snapshot["tp_sl_mode"] = "local_trade"
            snapshot["local_tp_sl_inst_id"] = symbol
        if strategy_forces_follow_signal(definition.strategy_id):
            snapshot["entry_side_mode"] = "follow_signal"
        config = _deserialize_strategy_config_snapshot(snapshot)
        if config is None:
            raise ValueError("策略参数无效，无法创建半自动任务。")
        normalized_config = replace(
            config,
            inst_id=symbol,
            trade_inst_id=symbol,
            strategy_id=definition.strategy_id,
            run_mode="trade",
        )
        if normalized_config.risk_amount is not None and normalized_config.risk_amount <= 0:
            raise ValueError("风险金必须大于 0。")
        if normalized_config.order_size < 0:
            raise ValueError("固定数量不能小于 0。")
        if normalized_config.risk_amount is None and normalized_config.order_size <= 0:
            raise ValueError("交易并下单模式下，风险金和固定数量至少填写一个。")
        return normalized_config

    def _load_semi_auto_desk_snapshot(self) -> None:
        try:
            snapshot = load_semi_auto_desk_snapshot()
        except Exception as exc:
            self._enqueue_log(f"读取半自动操盘台数据失败：{exc}")
            return
        self._semi_auto_desk_pools = list(snapshot.pools)
        self._semi_auto_desk_tasks = list(snapshot.tasks)
        if QuantApp._normalize_interrupted_semi_auto_tasks(self._semi_auto_desk_tasks, now=datetime.now()):
            self._save_semi_auto_desk_snapshot()
            self._enqueue_log("[半自动操盘台] 已处理程序重启前的未完成任务：等待信号任务需人工重新启动，持仓任务需人工核对。")

    def _semi_auto_desk_snapshot_for_ui(self) -> SemiAutoDeskSnapshot:
        return SemiAutoDeskSnapshot(
            pools=list(getattr(self, "_semi_auto_desk_pools", [])),
            tasks=list(getattr(self, "_semi_auto_desk_tasks", [])),
        )

    def _save_semi_auto_desk_snapshot(self) -> None:
        try:
            save_semi_auto_desk_snapshot(self._semi_auto_desk_snapshot_for_ui())
        except Exception as exc:
            self._enqueue_log(f"保存半自动操盘台数据失败：{exc}")

    def _semi_auto_pool_by_id(self, pool_id: str):
        normalized = str(pool_id or "").strip()
        return next((pool for pool in getattr(self, "_semi_auto_desk_pools", []) if pool.pool_id == normalized), None)

    def _semi_auto_task_by_id(self, task_id: str):
        normalized = str(task_id or "").strip()
        return next((task for task in getattr(self, "_semi_auto_desk_tasks", []) if task.task_id == normalized), None)

    def _next_semi_auto_pool_id(self) -> str:
        known = {pool.pool_id for pool in getattr(self, "_semi_auto_desk_pools", [])}
        index = 1
        while f"P{index:03d}" in known:
            index += 1
        return f"P{index:03d}"

    def _next_semi_auto_task_id(self, pool_id: str) -> str:
        prefix = f"{pool_id}-"
        known = {task.task_id for task in getattr(self, "_semi_auto_desk_tasks", [])}
        index = 1
        while f"{prefix}{index}" in known:
            index += 1
        return f"{prefix}{index}"

    def create_semi_auto_pool(self, name: str, api_name: str, initial_capital: Decimal) -> SemiAutoPoolRecord:
        normalized_name = str(name or "").strip()
        normalized_api = str(api_name or "").strip()
        if not normalized_name:
            raise ValueError("请填写操盘组合名称。")
        if not normalized_api:
            raise ValueError("请先选择 API 配置。")
        if initial_capital <= 0:
            raise ValueError("初始虚拟资金必须大于 0。")
        now = datetime.now()
        pool = SemiAutoPoolRecord(
            pool_id=self._next_semi_auto_pool_id(),
            name=normalized_name,
            api_name=normalized_api,
            initial_capital=initial_capital,
            created_at=now,
            updated_at=now,
        )
        self._semi_auto_desk_pools.append(pool)
        self._save_semi_auto_desk_snapshot()
        self._enqueue_log(f"[半自动操盘台] 已创建组合 {pool.pool_id} | {pool.name} | API={pool.api_name}")
        return pool

    def add_semi_auto_task(self, pool_id: str, template_payload: dict[str, object], mode: str) -> SemiAutoTaskRecord:
        pool = self._semi_auto_pool_by_id(pool_id)
        if pool is None:
            raise ValueError("请先选择操盘组合。")
        record = _strategy_template_record_from_payload(template_payload)
        if record is None:
            raise ValueError("当前策略配置无效，无法加入半自动操盘台。")
        normalized_mode = str(mode or "").strip()
        if normalized_mode not in {"evaluate_once", "wait_one"}:
            raise ValueError("一次性执行模式无效。")
        now = datetime.now()
        task = SemiAutoTaskRecord(
            task_id=self._next_semi_auto_task_id(pool.pool_id),
            pool_id=pool.pool_id,
            template_payload=dict(template_payload),
            mode=normalized_mode,
            symbol=record.symbol,
            direction_label=record.direction_label,
            bar=str(record.config.bar or "").strip(),
            created_at=now,
            updated_at=now,
        )
        self._semi_auto_desk_tasks.append(task)
        self._save_semi_auto_desk_snapshot()
        self._enqueue_log(f"[半自动操盘台] 已加入任务 {task.task_id} | {record.strategy_name} | {task.symbol}")
        return task

    def start_semi_auto_task(self, task_id: str) -> None:
        task = self._semi_auto_task_by_id(task_id)
        if task is None:
            raise ValueError("未找到半自动任务。")
        if task.status != "queued":
            raise ValueError("只有待启动任务可以启动。")
        pool = self._semi_auto_pool_by_id(task.pool_id)
        record = _strategy_template_record_from_payload(task.template_payload)
        if pool is None or record is None:
            task.status = "failed"
            task.ended_reason = "组合或策略配置缺失"
            task.ended_at = datetime.now()
            task.updated_at = task.ended_at
            self._save_semi_auto_desk_snapshot()
            raise ValueError(task.ended_reason)
        credentials = self._credentials_for_profile_or_none(pool.api_name)
        if credentials is None:
            raise ValueError(f"未找到 API：{pool.api_name}")
        definition = self._resolve_strategy_template_definition(record)
        config = replace(record.config, run_mode="trade")
        conflicting_task = QuantApp._semi_auto_net_position_conflict_task(
            self._semi_auto_desk_tasks,
            task,
            position_mode=config.position_mode,
        )
        if conflicting_task is not None:
            raise ValueError(
                "净持仓 net 不允许同币种多空任务同时运行；请等待相反方向任务结束，或把两个策略都设为双向持仓 long_short。"
            )
        notifier = self._build_notifier(config, pool.api_name)
        session_id = self._start_strategy_session(
            definition=definition,
            credentials=credentials,
            config=config,
            notifier=notifier,
            api_name=pool.api_name,
            direction_label=record.direction_label or definition.default_signal_label,
            run_mode_label="交易并下单",
            source_label=f"半自动组合 {pool.name}",
            select_session=False,
            allow_duplicate_launch=True,
            semi_auto_pool_id=pool.pool_id,
            semi_auto_task_id=task.task_id,
            semi_auto_mode=task.mode,
        )
        now = datetime.now()
        task.status = "running"
        task.session_id = session_id
        task.started_at = now
        task.updated_at = now
        pool.status = "running"
        pool.updated_at = now
        self._save_semi_auto_desk_snapshot()
        self._enqueue_log(f"[半自动操盘台] 已启动任务 {task.task_id} | 会话={session_id}")

    def cancel_semi_auto_task(self, task_id: str) -> None:
        task = self._semi_auto_task_by_id(task_id)
        if task is None:
            raise ValueError("未找到半自动任务。")
        if task.status == "opened" or task.status == "settling":
            raise ValueError("任务已有持仓或正在结算，请先使用策略会话的人工平仓功能。")
        if task.status not in {"queued", "running"}:
            raise ValueError("当前任务不能取消。")
        if task.status == "running" and task.session_id:
            self._request_stop_strategy_session(
                task.session_id,
                ended_reason="半自动任务已取消",
                source_label="半自动操盘台",
                show_dialog=False,
            )
        QuantApp._finish_semi_auto_task(self, task, status="cancelled", reason="人工取消")

    def open_semi_auto_pool_replay(self, pool_id: str, symbol: str, bar: str) -> None:
        normalized_pool_id = str(pool_id or "").strip()
        normalized_symbol = str(symbol or "").strip().upper()
        normalized_bar = str(bar or "").strip() or "1H"
        if self._semi_auto_pool_by_id(normalized_pool_id) is None:
            raise ValueError("未找到操盘组合。")
        records = [
            record
            for record in self._strategy_trade_ledger_records
            if str(getattr(record, "semi_auto_pool_id", "") or "").strip() == normalized_pool_id
            and str(getattr(record, "symbol", "") or "").strip().upper() == normalized_symbol
        ]
        markers = build_semi_auto_pool_replay_time_markers(normalized_pool_id, normalized_symbol, records)
        if not markers:
            raise ValueError("该组合在此币种上尚无已结算交易记录，无法复盘。")
        event_times = [marker.at for marker in markers]
        start_at = min(event_times) - timedelta(days=1)
        end_at = max(event_times) + timedelta(days=1)

        window = Toplevel(self.root)
        window.title(f"半自动复盘 - {normalized_symbol} [{normalized_bar}]")
        window.geometry("1280x760")
        window.minsize(980, 620)
        container = ttk.Frame(window, padding=12)
        container.pack(fill="both", expand=True)
        container.columnconfigure(0, weight=1)
        container.rowconfigure(1, weight=1)
        ttk.Label(
            container,
            text=f"组合 {normalized_pool_id} | {normalized_symbol} | 叠加 {len(markers) // 2} 笔已结算交易（所有策略、多空合并）",
        ).grid(row=0, column=0, sticky="w", pady=(0, 8))
        canvas = Canvas(container, background="#ffffff", highlightthickness=0, width=1120, height=620)
        canvas.grid(row=1, column=0, sticky="nsew")
        status_var = StringVar(value="正在加载复盘 K 线…")
        ttk.Label(container, textvariable=status_var, justify="left").grid(row=2, column=0, sticky="w", pady=(8, 0))
        snapshot_box: dict[str, object] = {}

        def render_current() -> None:
            snapshot = snapshot_box.get("snapshot")
            if snapshot is not None:
                render_strategy_live_chart(canvas, snapshot)

        canvas.bind("<Configure>", lambda _event: render_current())

        def apply_snapshot(snapshot, status: str) -> None:
            if not window.winfo_exists():
                return
            snapshot_box["snapshot"] = snapshot
            status_var.set(status)
            render_current()

        def load_replay() -> None:
            try:
                candles = self.client.get_candles_history_range(
                    normalized_symbol,
                    normalized_bar,
                    start_ts=int(start_at.timestamp() * 1000),
                    end_ts=int(end_at.timestamp() * 1000),
                    limit=0,
                    preload_count=min(DEFAULT_STRATEGY_LIVE_CHART_CANDLE_LIMIT, 120),
                )
                snapshot = build_strategy_live_chart_snapshot(
                    session_id=f"semi-auto:{normalized_pool_id}:{normalized_symbol}",
                    candles=candles,
                    time_markers=markers,
                    latest_price=candles[-1].close if candles else None,
                    note="半自动组合复盘：同币种全部策略、多空交易记录。",
                )
                self.root.after(0, lambda: apply_snapshot(snapshot, f"已加载 {len(candles)} 根 K 线。"))
            except Exception as exc:
                self.root.after(0, lambda message=str(exc): apply_snapshot(
                    build_strategy_live_chart_snapshot(
                        session_id=f"semi-auto:{normalized_pool_id}:{normalized_symbol}",
                        candles=(),
                        time_markers=markers,
                        note=f"K 线读取失败：{message}",
                    ),
                    f"复盘 K 线读取失败：{message}",
                ))

        threading.Thread(target=load_replay, daemon=True).start()
    @staticmethod
    def _entry_reference_ema_caption(strategy_id: str) -> str:
        return strategy_entry_reference_period_caption(strategy_id)

    @staticmethod
    def _format_session_started_at(value: datetime) -> str:
        return value.strftime("%m-%d %H:%M:%S")

    @staticmethod
    def _running_session_all_columns() -> tuple[str, ...]:
        return (
            "session",
            "trader",
            "email",
            "api",
            "account_equity",
            "source_type",
            "strategy",
            "mode",
            "symbol",
            "market_price",
            "bar",
            "direction",
            "risk_amount",
            "open_qty",
            "entry_price",
            "stop_price",
            "next_stop_price",
            "take_profit",
            "live_pnl",
            "current_r",
            "pnl",
            "last_pnl",
            "status",
            "started",
            "stop_amount",
        )

    @staticmethod
    def _running_session_default_display_columns() -> tuple[str, ...]:
        return (
            "session",
            "api",
            "strategy",
            "mode",
            "symbol",
            "bar",
            "direction",
            "market_price",
            "open_qty",
            "entry_price",
            "current_r",
            "stop_price",
            "next_stop_price",
            "stop_amount",
            "take_profit",
            "live_pnl",
            "pnl",
            "last_pnl",
            "status",
            "started",
            "account_equity",
            "risk_amount",
        )

    @staticmethod
    def _running_session_column_heading_text(column_id: str) -> str:
        return {
            "session": "会话(双击日志)",
            "trader": "交易员(双击打开)",
            "email": "邮件(双击切换)",
            "api": "API",
            "account_equity": "账户总权益",
            "source_type": "来源类型",
            "strategy": "策略",
            "mode": "模式",
            "symbol": "标的(双击K线)",
            "market_price": "实时价格",
            "bar": "周期",
            "direction": "方向",
            "risk_amount": "风险金",
            "open_qty": "开仓数量",
            "entry_price": "开仓价",
            "stop_price": "止损价",
            "next_stop_price": "下次上移价",
            "stop_amount": "止损金额",
            "take_profit": "止盈价",
            "live_pnl": "实时浮盈亏",
            "current_r": "R损失空间",
            "pnl": "净盈亏",
            "last_pnl": "上次净盈亏",
            "status": "状态",
            "started": "启动时间",
        }.get(str(column_id or "").strip(), str(column_id or "").strip())

    @staticmethod
    def _normalize_running_session_display_columns(columns: object) -> tuple[str, ...]:
        allowed = UiStrategySessionsMixin._running_session_all_columns()
        if isinstance(columns, str):
            raw_items = [part for part in columns.split() if str(part).strip()]
        elif isinstance(columns, (tuple, list)):
            raw_items = [str(part).strip() for part in columns if str(part).strip()]
        else:
            raw_items = []
        normalized: list[str] = []
        for column_id in raw_items:
            if column_id in allowed and column_id not in normalized:
                normalized.append(column_id)
        if not normalized:
            return UiStrategySessionsMixin._running_session_default_display_columns()
        return tuple(normalized)

    def _apply_running_session_display_columns(self) -> None:
        columns = self._normalize_running_session_display_columns(
            getattr(self, "_running_session_display_columns", ())
        )
        self._running_session_display_columns = columns
        tree = getattr(self, "session_tree", None)
        if tree is not None:
            try:
                tree.configure(displaycolumns=columns)
            except Exception:
                pass
        column_vars = getattr(self, "_running_session_column_vars", None)
        if isinstance(column_vars, dict):
            for column_id, variable in column_vars.items():
                try:
                    variable.set(column_id in columns)
                except Exception:
                    pass

    def _toggle_running_session_column(self, column_id: str) -> None:
        allowed = self._running_session_all_columns()
        normalized_id = str(column_id or "").strip()
        if normalized_id not in allowed:
            return
        column_vars = getattr(self, "_running_session_column_vars", None)
        visible = True
        if isinstance(column_vars, dict) and normalized_id in column_vars:
            try:
                visible = bool(column_vars[normalized_id].get())
            except Exception:
                visible = True
        current = list(
            self._normalize_running_session_display_columns(getattr(self, "_running_session_display_columns", ()))
        )
        if visible:
            if normalized_id not in current:
                insert_after = [item for item in allowed if item == normalized_id or item in current]
                target_index = len(insert_after) - 1
                if target_index < 0:
                    current.append(normalized_id)
                else:
                    current.insert(target_index, normalized_id)
        else:
            current = [item for item in current if item != normalized_id]
        normalized = self._normalize_running_session_display_columns(tuple(current))
        self._running_session_display_columns = normalized
        self._apply_running_session_display_columns()
        self._on_notification_settings_changed()
        refresh = getattr(self, "_refresh_running_session_tree", None)
        if callable(refresh):
            refresh()

    def _show_running_session_column_menu(self) -> None:
        menu = getattr(self, "_running_session_column_menu", None)
        button = getattr(self, "_running_session_columns_button", None)
        if menu is None or button is None:
            return
        try:
            menu.tk_popup(button.winfo_rootx(), button.winfo_rooty() + button.winfo_height())
        finally:
            try:
                menu.grab_release()
            except Exception:
                pass

    @staticmethod
    def _session_runtime_entry_price_text(session: StrategySession) -> str:
        trade = getattr(session, "active_trade", None)
        if trade is None:
            return "-"
        value = trade.entry_price
        if value is None:
            value = trade.pending_entry_reference
        return _format_optional_decimal(value)

    @staticmethod
    def _session_runtime_stop_price_text(session: StrategySession) -> str:
        trade = getattr(session, "active_trade", None)
        if trade is None:
            return "-"
        value = trade.current_stop_price
        if value is None:
            value = trade.initial_stop_price
        if value is None:
            value = trade.pending_stop_price
        return _format_optional_decimal(value)

    def _session_runtime_market_price_text(self, session: StrategySession) -> str:
        trade_inst_id = _session_trade_inst_id(session)
        if not trade_inst_id:
            return "-"
        config = getattr(session, "config", None)
        snapshot_provider = getattr(self, "_positions_snapshot_for_session", None)
        snapshot = snapshot_provider(session) if callable(snapshot_provider) else None
        expected_sides = _session_expected_position_sides(session)
        if snapshot is not None:
            for position in getattr(snapshot, "positions", ()):
                if _position_matches_session_live_pnl(
                    position,
                    trade_inst_id=trade_inst_id,
                    expected_sides=expected_sides,
                ):
                    price = getattr(position, "mark_price", None) or getattr(position, "last_price", None)
                    if price is not None and price > 0:
                        return _format_optional_decimal(price)
            prices = dict(getattr(snapshot, "market_prices", {}) or {})
            snapshot_price = prices.get(trade_inst_id)
            if snapshot_price is not None and snapshot_price > 0:
                return _format_optional_decimal(snapshot_price)
        cache = getattr(self, "_running_session_market_price_cache", {})
        cache_key = (
            str(getattr(session, "api_name", "") or "").strip(),
            str(getattr(config, "environment", "") or "").strip().lower(),
            trade_inst_id,
        )
        cached = cache.get(cache_key) if isinstance(cache, dict) else None
        return _format_optional_decimal(cached[0] if isinstance(cached, tuple) and cached else None)

    def _session_runtime_next_stop_move_price_text(self, session: StrategySession) -> str:
        """Return the next dynamic-stop trigger price for the active trade."""
        trade = getattr(session, "active_trade", None)
        config = getattr(session, "config", None)
        if trade is None or config is None or str(getattr(config, "take_profit_mode", "") or "") != "dynamic":
            return "-"
        entry_price = trade.entry_price or trade.pending_entry_reference
        initial_stop = trade.initial_stop_price or trade.pending_stop_price
        current_stop = trade.current_stop_price or initial_stop
        if entry_price is None or initial_stop is None or current_stop is None:
            return "-"
        risk_per_unit = abs(entry_price - initial_stop)
        direction_sign = UiStrategySessionsMixin._strategy_trade_direction_sign(session)
        if risk_per_unit <= 0 or direction_sign not in {-1, 1}:
            return "-"

        trade_inst_id = _session_trade_inst_id(session)
        if not trade_inst_id:
            return "-"
        instruments: dict[str, Instrument] = {}
        snapshot_provider = getattr(self, "_positions_snapshot_for_session", None)
        if callable(snapshot_provider):
            try:
                snapshot = snapshot_provider(session)
            except Exception:
                snapshot = None
            if snapshot is not None:
                instruments = dict(getattr(snapshot, "position_instruments", {}) or {})
        if not instruments:
            instruments = dict(getattr(self, "_position_instruments", {}) or {})
        instrument = instruments.get(trade_inst_id) or instruments.get(trade_inst_id.upper())
        tick_size = getattr(instrument, "tick_size", None) if instrument is not None else None
        if tick_size is None or tick_size <= 0:
            return "-"

        direction = "long" if direction_sign > 0 else "short"
        try:
            next_trigger_r = _infer_dynamic_next_trigger_r_from_stop(
                direction=direction,
                entry_price=entry_price,
                current_stop_loss=current_stop,
                risk_per_unit=risk_per_unit,
                tick_size=tick_size,
                config=config,
            )
            return _dynamic_next_trigger_price_text(
                direction=direction,
                entry_price=entry_price,
                risk_per_unit=risk_per_unit,
                next_trigger_r=next_trigger_r,
                tick_size=tick_size,
                dynamic_fee_offset_enabled=_live_ema55_slope_dynamic_fee_offset_enabled(config),
            ) or "-"
        except Exception:
            return "-"

    def _session_runtime_price_delta_amount(
        self,
        session: StrategySession,
        *,
        entry_price: Decimal | None,
        size: Decimal | None,
    ) -> Decimal | None:
        """Return the base-asset amount used by linear contract price PnL."""
        if entry_price is None or entry_price <= 0 or size is None or size <= 0:
            return None
        trade_inst_id = _session_trade_inst_id(session)
        if not trade_inst_id:
            return None
        instruments: dict[str, Instrument] = {}
        snapshot_provider = getattr(self, "_positions_snapshot_for_session", None)
        if callable(snapshot_provider):
            try:
                snapshot = snapshot_provider(session)
            except Exception:
                snapshot = None
            if snapshot is not None:
                instruments = dict(getattr(snapshot, "position_instruments", {}) or {})
        if not instruments:
            instruments = dict(getattr(self, "_position_instruments", {}) or {})
        amount, currency = _history_display_amount(
            inst_id=trade_inst_id,
            inst_type=infer_inst_type(trade_inst_id),
            size=abs(size),
            reference_price=entry_price,
            instruments=instruments,
            use_swap_contract_fallback=True,
        )
        base_currency = _extract_asset_key(trade_inst_id).upper()
        quote_currency = (_extract_quote_key(trade_inst_id) or "").upper()
        if (
            amount is None
            or amount <= 0
            or not base_currency
            or currency != base_currency
            or quote_currency not in {"USDT", "USD", "USDC"}
        ):
            return None
        return amount

    def _session_runtime_risk_basis_usdt(self, session: StrategySession) -> Decimal | None:
        trade = getattr(session, "active_trade", None)
        planned = getattr(trade, "planned_risk_usdt", None) if trade is not None else None
        if planned is not None and planned > 0:
            return planned
        entry_price = (
            getattr(trade, "entry_price", None)
            or getattr(trade, "pending_entry_reference", None)
            if trade is not None
            else None
        )
        initial_stop = (
            getattr(trade, "initial_stop_price", None)
            or getattr(trade, "pending_stop_price", None)
            if trade is not None
            else None
        )
        size = getattr(trade, "size", None) if trade is not None else None
        amount = UiStrategySessionsMixin._session_runtime_price_delta_amount(
            self,
            session,
            entry_price=entry_price,
            size=abs(size) if size is not None else None,
        )
        direction_sign = UiStrategySessionsMixin._strategy_trade_direction_sign(session)
        if (
            amount is not None
            and entry_price is not None
            and initial_stop is not None
            and initial_stop > 0
            and direction_sign
        ):
            calculated = abs(initial_stop - entry_price) * amount
            if calculated > 0:
                return calculated
        configured = getattr(getattr(session, "config", None), "risk_amount", None)
        return configured if configured is not None and configured > 0 else None

    def _session_runtime_stop_loss_amount(self, session: StrategySession) -> Decimal | None:
        trade = getattr(session, "active_trade", None)
        if trade is None:
            return None
        entry_price = trade.entry_price or trade.pending_entry_reference
        stop_price = trade.current_stop_price or trade.initial_stop_price or trade.pending_stop_price
        size = trade.size
        direction_sign = UiStrategySessionsMixin._strategy_trade_direction_sign(session)
        amount = UiStrategySessionsMixin._session_runtime_price_delta_amount(
            self,
            session,
            entry_price=entry_price,
            size=abs(size) if size is not None else None,
        )
        if (
            amount is None
            or entry_price is None
            or stop_price is None
            or stop_price <= 0
            or not direction_sign
        ):
            return None
        return (stop_price - entry_price) * amount * Decimal(direction_sign)

    @staticmethod
    def _session_runtime_risk_price_distance(session: StrategySession) -> Decimal | None:
        """Return the one-R price distance, independent of position size."""
        trade = getattr(session, "active_trade", None)
        if trade is None:
            return None
        entry_price = trade.entry_price or trade.pending_entry_reference
        stop_price = trade.initial_stop_price or trade.pending_stop_price or trade.current_stop_price
        if entry_price is None or stop_price is None or entry_price <= 0 or stop_price <= 0:
            return None
        distance = abs(entry_price - stop_price)
        return distance if distance > 0 else None

    @staticmethod
    def _session_runtime_r_text(value: Decimal | None, risk_basis: Decimal | None) -> str:
        if value is None or risk_basis is None or risk_basis <= 0:
            return ""
        return f"{_format_optional_decimal_fixed(value / risk_basis, places=2, with_sign=True)}R"

    def _session_runtime_usdt_with_r_text(
        self,
        session: StrategySession,
        value: Decimal | None,
        *,
        risk_basis: Decimal | None = None,
    ) -> str:
        amount_text = _format_optional_usdt_precise(value, places=2)
        if value is None:
            return amount_text
        if risk_basis is None:
            risk_basis = UiStrategySessionsMixin._session_runtime_risk_basis_usdt(self, session)
        r_text = UiStrategySessionsMixin._session_runtime_r_text(
            value,
            risk_basis,
        )
        return f"{amount_text} U（{r_text}）" if r_text else f"{amount_text} U"

    def _session_runtime_stop_loss_text(self, session: StrategySession) -> str:
        amount = UiStrategySessionsMixin._session_runtime_stop_loss_amount(self, session)
        if amount is None:
            return "-"
        risk_basis = UiStrategySessionsMixin._session_runtime_risk_basis_usdt(self, session)
        r_text = UiStrategySessionsMixin._session_runtime_r_text(amount, risk_basis)
        amount_text = _format_optional_usdt_precise(amount, places=2)
        return f"{amount_text} U（{r_text}）" if r_text else f"{amount_text} U"

    @staticmethod
    def _session_runtime_take_profit_text(session: StrategySession) -> str:
        trade = getattr(session, "active_trade", None)
        if trade is None:
            return "-"
        return _format_optional_decimal(trade.pending_take_profit)

    @staticmethod
    def _session_recovery_reason_text(session: StrategySession) -> str:
        status = str(getattr(session, "status", "") or "").strip()
        if status not in {"待恢复", "恢复中"}:
            return ""
        last_message = str(getattr(session, "last_message", "") or "").strip()
        if last_message.startswith("策略停止，原因："):
            detail = last_message.partition("：")[2].strip()
            if detail and detail not in {"恢复中", "恢复启动失败"}:
                return detail
        ended_reason = str(getattr(session, "ended_reason", "") or "").strip()
        if not ended_reason or ended_reason == "恢复中":
            return ""
        if ended_reason == "应用关闭后待恢复接管":
            return "等待恢复接管"
        if ended_reason == "恢复启动失败":
            return "恢复线程启动失败"
        return ended_reason

    @staticmethod
    def _session_recovery_reason_summary(session: StrategySession, *, max_length: int = 12) -> str:
        text = UiStrategySessionsMixin._session_recovery_reason_text(session)
        if not text:
            return ""
        summary = text
        replacements = (
            ("恢复接管结束：", ""),
            ("当前", ""),
            ("。", ""),
        )
        for source, target in replacements:
            summary = summary.replace(source, target)
        if "is not defined" in summary or "NameError" in summary:
            summary = "代码异常"
        elif "未检测到可接管仓位" in summary:
            summary = "无可接管仓位"
        elif "恢复线程启动失败" in summary:
            summary = "启动失败"
        elif "等待恢复接管" in summary:
            summary = "等待恢复"
        elif "恢复为托管持仓监控" in summary or "托管持仓监控" in summary:
            summary = "托管监控"
        elif "读取当前持仓失败" in summary:
            summary = "持仓读取失败"
        elif "未找到该会话对应的 API 凭证" in summary:
            summary = "缺少API凭证"
        elif "缺少有效开仓价" in summary:
            summary = "缺少开仓价"
        elif "无法判断当前持仓方向" in summary:
            summary = "方向判断失败"
        elif "拒绝接管现有持仓" in summary:
            summary = "拒绝误接管"
        summary = summary.strip(" |，；。")
        if len(summary) > max_length:
            summary = f"{summary[:max_length]}..."
        return summary

    @staticmethod
    def _runtime_heartbeat_control_message(label: str) -> str:
        normalized = str(label or "").strip() or "持仓监控"
        return f"{_SESSION_RUNTIME_HEARTBEAT_PREFIX}{normalized}"

    @staticmethod
    def _parse_runtime_heartbeat_control_message(message: str) -> str | None:
        text = str(message or "").strip()
        if not text.startswith(_SESSION_RUNTIME_HEARTBEAT_PREFIX):
            return None
        label = text[len(_SESSION_RUNTIME_HEARTBEAT_PREFIX) :].strip()
        return label or "持仓监控"

    @staticmethod
    def _runtime_heartbeat_label_from_message(message: str) -> str | None:
        text = str(message or "").strip()
        if not text:
            return None
        if "OKX 动态止损" in text or "恢复动态止损接管" in text:
            return "OKX动态止损"
        if "本地止盈止损监控" in text or "恢复本地止盈止损监控" in text:
            return "本地止盈止损"
        if "OKX 托管持仓" in text or "恢复为托管持仓监控" in text:
            return "OKX托管持仓"
        if "交易员虚拟止损监控" in text:
            return "交易员虚拟止损"
        return None

    @staticmethod
    def _runtime_heartbeat_age_text(total_seconds: float) -> str:
        seconds = max(int(total_seconds), 0)
        days, seconds = divmod(seconds, 86400)
        hours, seconds = divmod(seconds, 3600)
        minutes, seconds = divmod(seconds, 60)
        parts: list[str] = []
        if days > 0:
            parts.append(f"{days}天")
        if hours > 0:
            parts.append(f"{hours}小时")
        if minutes > 0 and days == 0:
            parts.append(f"{minutes}分")
        if not parts:
            parts.append(f"{seconds}秒")
        return "".join(parts[:2])

    def _touch_session_runtime_heartbeat(
        self,
        session: StrategySession,
        label: str,
        *,
        observed_at: datetime | None = None,
    ) -> None:
        session.last_runtime_heartbeat_at = observed_at or datetime.now()
        session.last_runtime_heartbeat_label = str(label or "").strip() or session.last_runtime_heartbeat_label or "持仓监控"
        session.runtime_alert = ""
        session.runtime_heartbeat_timeout_logged_at = None

    @staticmethod
    def _clear_session_runtime_heartbeat(session: StrategySession) -> None:
        session.last_runtime_heartbeat_at = None
        session.last_runtime_heartbeat_label = ""
        session.runtime_alert = ""
        session.runtime_heartbeat_timeout_logged_at = None

    @staticmethod
    def _session_runtime_heartbeat_expected(session: StrategySession) -> bool:
        if session.active_trade is None:
            return False
        status_text = str(session.runtime_status or "").strip()
        if any(token in status_text for token in ("持仓监控", "托管持仓", "人工接管")):
            return True
        heartbeat_label = str(getattr(session, "last_runtime_heartbeat_label", "") or "").strip()
        return heartbeat_label in {"OKX动态止损", "本地止盈止损", "OKX托管持仓", "交易员虚拟止损"}

    @staticmethod
    def _session_runtime_heartbeat_timeout_seconds(session: StrategySession) -> float:
        poll_seconds = max(float(getattr(session.config, "poll_seconds", 30.0) or 30.0), 1.0)
        return max(
            poll_seconds * _SESSION_RUNTIME_HEARTBEAT_TIMEOUT_POLLS,
            _SESSION_RUNTIME_HEARTBEAT_TIMEOUT_MIN_SECONDS,
        )

    def _session_runtime_heartbeat_note(self, session: StrategySession, *, now: datetime | None = None) -> str:
        heartbeat_at = getattr(session, "last_runtime_heartbeat_at", None)
        label = str(getattr(session, "last_runtime_heartbeat_label", "") or "").strip() or "持仓监控"
        if heartbeat_at is None:
            return "最后心跳：尚未收到"
        checked_at = now or datetime.now()
        age_text = self._runtime_heartbeat_age_text((checked_at - heartbeat_at).total_seconds())
        suffix = "（已超时）" if getattr(session, "runtime_alert", "") else f"（距今 {age_text}）"
        return f"最后心跳：{label} | {_format_history_datetime(heartbeat_at)}{suffix}"

    def _update_session_runtime_heartbeat_state(self, session: StrategySession) -> None:
        session.runtime_alert = ""
        if not self._session_runtime_heartbeat_expected(session):
            self._clear_session_runtime_heartbeat(session)
            return
        now = datetime.now()
        timeout_seconds = self._session_runtime_heartbeat_timeout_seconds(session)
        heartbeat_at = getattr(session, "last_runtime_heartbeat_at", None)
        reference_at = heartbeat_at or session.started_at
        stale_seconds = (now - reference_at).total_seconds()
        if stale_seconds < timeout_seconds:
            session.runtime_heartbeat_timeout_logged_at = None
            return
        session.runtime_alert = "监控心跳超时"
        if session.runtime_heartbeat_timeout_logged_at is not None:
            return
        session.runtime_heartbeat_timeout_logged_at = now
        label = str(getattr(session, "last_runtime_heartbeat_label", "") or "").strip() or "持仓监控"
        if heartbeat_at is None:
            heartbeat_text = "尚未收到"
        else:
            heartbeat_text = _format_history_datetime(heartbeat_at)
        self._log_session_message(
            session,
            " | ".join(
                [
                    "监控心跳超时",
                    f"类型={label}",
                    f"最后心跳={heartbeat_text}",
                    f"超时={self._runtime_heartbeat_age_text(stale_seconds)}",
                    "请核对 OKX 持仓、止损委托与策略监控状态。",
                ]
            ),
        )

    @staticmethod
    def _format_strategy_symbol_display(signal_symbol: str, trade_symbol: str | None) -> str:
        normalized_signal = signal_symbol.strip().upper()
        normalized_trade = (trade_symbol or normalized_signal).strip().upper()
        if not normalized_signal:
            return normalized_trade
        if normalized_trade == normalized_signal:
            return normalized_signal
        return f"{normalized_signal} -> {normalized_trade}"

    @staticmethod
    def _format_optional_positive_entry_decimal(value: Decimal | None) -> str:
        if value is None or value <= 0:
            return ""
        return _format_entry_decimal(value)

    @staticmethod
    def _parse_optional_nonnegative_decimal_input(raw: str, field_name: str) -> Decimal | None:
        cleaned = raw.strip()
        if not cleaned:
            return None
        try:
            value = Decimal(cleaned)
        except InvalidOperation as exc:
            raise ValueError(f"{field_name} 不是有效数字") from exc
        if value < 0:
            raise ValueError(f"{field_name} 不能小于 0")
        return value

    @staticmethod
    def _default_strategy_template_filename(record: StrategyTemplateRecord) -> str:
        raw = f"{record.strategy_name or record.strategy_id}_{record.symbol or 'strategy'}"
        sanitized = re.sub(r'[\\/:*?"<>|]+', "_", raw).strip(" ._")
        return f"{sanitized or 'strategy_template'}.json"

    def _resolve_strategy_template_definition(self, record: StrategyTemplateRecord) -> StrategyDefinition:
        try:
            return get_strategy_definition(record.strategy_id)
        except KeyError:
            if record.strategy_name and record.strategy_name in self._strategy_name_to_id:
                return get_strategy_definition(self._strategy_name_to_id[record.strategy_name])
        raise ValueError(f"当前版本不认识这个策略：{record.strategy_id}")

    def _ensure_importable_strategy_symbols(self, symbol: str, local_tp_sl_symbol: str | None = None) -> None:
        normalized_symbol = _normalize_symbol_input(symbol)
        if normalized_symbol and normalized_symbol not in self._default_symbol_values:
            self._default_symbol_values.append(normalized_symbol)
        merged = list(dict.fromkeys(self._default_symbol_values))
        custom_values = ["", *merged]
        normalized_local = _normalize_symbol_input(local_tp_sl_symbol or "")
        if normalized_local and normalized_local not in custom_values:
            custom_values.append(normalized_local)
        self._default_symbol_values = merged
        self._custom_trigger_symbol_values = custom_values
        if hasattr(self, "symbol_combo") and self.symbol_combo is not None:
            self.symbol_combo["values"] = merged
        if hasattr(self, "local_tp_sl_symbol_combo") and self.local_tp_sl_symbol_combo is not None:
            self.local_tp_sl_symbol_combo["values"] = custom_values

    def _apply_strategy_template_record(self, record: StrategyTemplateRecord) -> tuple[StrategyDefinition, str, str]:
        definition = self._resolve_strategy_template_definition(record)
        resolved_api_name, api_note = _resolve_import_api_profile(
            record.api_name,
            self._current_credential_profile(),
            set(self._credential_profiles.keys()),
        )
        if (
            resolved_api_name
            and resolved_api_name in self._credential_profiles
            and resolved_api_name != self._current_credential_profile()
        ):
            if not self._ensure_credential_profile_access(resolved_api_name, prompt=True):
                raise ValueError(f"API 配置 {resolved_api_name} 未完成密码验证。")
            self._apply_credentials_profile(resolved_api_name, log_change=False)
        target_api_name = resolved_api_name or self._current_credential_profile()
        target_environment_label = self._environment_label_for_profile(target_api_name)

        self.strategy_name.set(definition.name)
        self._on_strategy_selected()

        launch_symbol = _launcher_symbol_from_strategy_config(definition.strategy_id, record.config)
        custom_symbol = (record.config.local_tp_sl_inst_id or "").strip().upper()
        self._ensure_importable_strategy_symbols(launch_symbol, custom_symbol)

        self.symbol.set(launch_symbol)
        self.trade_symbol.set(launch_symbol)
        self.local_tp_sl_symbol.set(custom_symbol)
        self.bar.set(record.config.bar)
        self.ema_type.set(str(record.config.resolved_ema_type()).upper())
        self.ema_period.set(str(record.config.ema_period))
        self.trend_ema_type.set(str(record.config.resolved_trend_ema_type()).upper())
        self.trend_ema_period.set(str(record.config.trend_ema_period))
        self.big_ema_period.set(str(record.config.big_ema_period))
        self.entry_reference_ema_type.set(str(record.config.resolved_entry_reference_ema_type()).upper())
        self.entry_reference_ema_period.set(str(record.config.entry_reference_ema_period))
        self.atr_period.set(str(record.config.atr_period))
        sar_version = getattr(self, "sar_version", None)
        if sar_version is not None:
            sar_version.set(str(record.config.sar_version))
        self.stop_atr.set(_format_entry_decimal(record.config.atr_stop_multiplier))
        self.take_atr.set(_format_entry_decimal(record.config.atr_take_multiplier))
        self.risk_amount.set(self._format_optional_positive_entry_decimal(record.config.risk_amount))
        self.order_size.set(self._format_optional_positive_entry_decimal(record.config.order_size))
        self.poll_seconds.set(_format_entry_float(record.config.poll_seconds))
        self.signal_mode_label.set(
            _strategy_template_direction_label(
                definition.strategy_id,
                record.config,
                fallback=record.direction_label or definition.default_signal_label,
            )
        )
        self.take_profit_mode_label.set(
            _reverse_lookup_label(TAKE_PROFIT_MODE_OPTIONS, record.config.take_profit_mode, "动态止盈")
        )
        self.max_entries_per_trend.set(str(record.config.max_entries_per_trend))
        if hasattr(self, "reentry_confirmation_enabled"):
            self.reentry_confirmation_enabled.set(bool(record.config.reentry_confirmation_enabled))
            self.reentry_confirmation_min_sequence.set(str(record.config.reentry_confirmation_min_sequence))
            self.reentry_confirmation_ma_type.set(str(record.config.resolved_reentry_confirmation_ma_type()).upper())
            self.reentry_confirmation_ma_period.set(str(record.config.reentry_confirmation_ma_period))
        self.trend_ema_slope_filter_enabled.set(bool(record.config.trend_ema_slope_filter_enabled))
        self.trend_ema_slope_filter_min_ratio.set(_format_entry_decimal(record.config.trend_ema_slope_filter_min_ratio))
        self.atr_percentile_filter_max.set(_format_entry_decimal(record.config.atr_percentile_filter_max))
        self.body_retest_breakdown_atr_multiplier.set(
            _format_entry_decimal(record.config.body_retest_breakdown_atr_multiplier)
        )
        self.body_retest_retest_atr_multiplier.set(
            _format_entry_decimal(record.config.body_retest_retest_atr_multiplier)
        )
        self.body_retest_stop_buffer_atr_multiplier.set(
            _format_entry_decimal(record.config.body_retest_stop_buffer_atr_multiplier)
        )
        self.body_retest_body_atr_limit.set(_format_entry_decimal(record.config.body_retest_body_atr_limit))
        self.body_retest_watch_bars.set(str(record.config.body_retest_watch_bars))
        self.startup_chase_current_signal.set(bool(record.config.startup_chase_current_signal))
        self.startup_chase_window_seconds.set(str(record.config.startup_chase_window_seconds))
        self.daily_filter_enabled.set(bool(record.config.daily_filter_enabled))
        self.daily_filter_boundary_label.set(
            _reverse_lookup_label(
                DAILY_FILTER_BOUNDARY_LABEL_TO_VALUE,
                str(record.config.daily_filter_boundary),
                "交易所1D",
            )
        )
        self.daily_filter_mode_label.set(
            _reverse_lookup_label(
                DAILY_FILTER_MODE_LABEL_TO_VALUE,
                str(record.config.daily_filter_mode),
                "关闭",
            )
        )
        self.daily_filter_scope_label.set(
            _reverse_lookup_label(
                DAILY_FILTER_SCOPE_LABEL_TO_VALUE,
                str(record.config.daily_filter_scope),
                "多空都过滤",
            )
        )
        self.daily_filter_ma_type.set(str(record.config.daily_filter_ma_type).upper())
        self.daily_filter_period.set(str(record.config.daily_filter_period))
        self.ema55_slope_exit_enabled.set(bool(record.config.ema55_slope_exit_enabled))
        self.ema55_slope_lock_profit_enabled.set(bool(record.config.ema55_slope_lock_profit_enabled))
        self.dynamic_two_r_break_even.set(record.config.dynamic_two_r_break_even)
        self.dynamic_break_even_trigger_r.set(str(max(int(record.config.dynamic_break_even_trigger_r), 1)))
        self.ema55_slope_lock_profit_trigger_r.set(str(max(int(record.config.ema55_slope_lock_profit_trigger_r), 2)))
        self.ema55_slope_negative_entry_bars.set(str(max(int(record.config.ema55_slope_negative_entry_bars), 1)))
        self.dynamic_first_lock_r.set(str(max(int(record.config.dynamic_first_lock_r), 0)))
        self.dynamic_trailing_step_r.set(str(max(int(record.config.dynamic_trailing_step_r), 1)))
        self.dynamic_protection_rules_json.set(
            json.dumps(dynamic_protection_rules_to_payload(record.config.resolved_dynamic_protection_rules()), ensure_ascii=False)
        )
        if hasattr(self, "_rebuild_dynamic_protection_rule_editor"):
            self._rebuild_dynamic_protection_rule_editor()
        self.dynamic_fee_offset_enabled.set(record.config.dynamic_fee_offset_enabled)
        self.time_stop_break_even_enabled.set(record.config.time_stop_break_even_enabled)
        self.time_stop_break_even_bars.set(str(record.config.time_stop_break_even_bars))
        self.trend_ema_close_exit_after_trigger_r_enabled.set(
            bool(record.config.trend_ema_close_exit_after_trigger_r_enabled)
        )
        self.trend_ema_close_exit_after_trigger_r.set(str(record.config.resolved_trend_ema_close_exit_after_trigger_r()))
        self.run_mode_label.set(_reverse_lookup_label(RUN_MODE_OPTIONS, record.config.run_mode, record.run_mode_label))
        self.trade_mode_label.set(_reverse_lookup_label(TRADE_MODE_OPTIONS, record.config.trade_mode, "全仓 cross"))
        self.position_mode_label.set(
            _reverse_lookup_label(POSITION_MODE_OPTIONS, record.config.position_mode, "净持仓 net")
        )
        self.trigger_type_label.set(
            _reverse_lookup_label(TRIGGER_TYPE_OPTIONS, record.config.tp_sl_trigger_type, "标记价格 mark")
        )
        self.tp_sl_mode_label.set(_launcher_tp_sl_mode_label(record.config.tp_sl_mode))
        self.entry_side_mode_label.set(
            _reverse_lookup_label(ENTRY_SIDE_MODE_OPTIONS, record.config.entry_side_mode, "跟随信号")
        )
        self.environment_label.set(target_environment_label)
        if strategy_forces_local_trade(definition.strategy_id):
            self.trade_symbol.set(launch_symbol)
            self.local_tp_sl_symbol.set(launch_symbol)
            self.tp_sl_mode_label.set("按交易标的价格（本地）")
        if strategy_forces_follow_signal(definition.strategy_id):
            self.entry_side_mode_label.set("跟随信号")
        self._apply_strategy_parameter_fixed_values(definition.strategy_id, definition=definition)
        self._sync_dynamic_take_profit_controls()
        if hasattr(self, "_sync_btc_ema55_slope_short_controls"):
            self._sync_btc_ema55_slope_short_controls()
        QuantApp._sync_daily_filter_controls(self)
        QuantApp._sync_entry_side_mode_controls(self)
        return definition, resolved_api_name, api_note

    def export_selected_session_template(self) -> None:
        session = self._selected_session()
        if session is None:
            messagebox.showinfo("提示", "请先在运行中策略列表中选中一条策略。")
            return
        record = _strategy_template_record_from_payload(_build_strategy_template_payload(session))
        if record is None:
            messagebox.showerror("导出失败", "当前选中策略缺少可导出的有效配置。")
            return
        target = filedialog.asksaveasfilename(
            parent=self.root,
            title="导出策略参数",
            defaultextension=".json",
            filetypes=(("JSON 文件", "*.json"), ("所有文件", "*.*")),
            initialfile=self._default_strategy_template_filename(record),
        )
        if not target:
            return
        payload = _build_strategy_template_payload(session)
        try:
            Path(target).write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception as exc:
            messagebox.showerror("导出失败", f"写入策略参数文件失败：{exc}")
            return
        self._enqueue_log(f"{session.log_prefix} 已导出策略参数：{target}")
        messagebox.showinfo(
            "导出完成",
            "已导出策略参数文件。\n\n文件不包含 API 密钥，可在其他机器导入后复用当前参数。",
        )

    def import_strategy_template(self) -> None:
        source = filedialog.askopenfilename(
            parent=self.root,
            title="导入策略参数",
            filetypes=(("JSON 文件", "*.json"), ("所有文件", "*.*")),
        )
        if not source:
            return
        try:
            payload = json.loads(Path(source).read_text(encoding="utf-8-sig"))
            record = _strategy_template_record_from_payload(payload)
            if record is None:
                raise ValueError("文件缺少有效的策略配置快照。")
            definition, resolved_api_name, api_note = self._apply_strategy_template_record(record)
        except Exception as exc:
            messagebox.showerror("导入失败", str(exc))
            return

        applied_api = resolved_api_name or self._current_credential_profile()
        self._finish_strategy_template_import(
            source=source,
            record=record,
            definition=definition,
            applied_api=applied_api,
            api_note=api_note,
        )

    def _next_trader_desk_import_id(self) -> str:
        max_index = 0
        for collection in (
            getattr(self, "_trader_desk_drafts", []),
            getattr(self, "_trader_desk_runs", []),
            getattr(self, "_trader_desk_slots", []),
            getattr(self, "_trader_desk_events", []),
        ):
            for item in collection:
                trader_id = str(getattr(item, "trader_id", "") or "").strip().upper()
                match = re.fullmatch(r"T(\d+)", trader_id)
                if match is not None:
                    max_index = max(max_index, int(match.group(1)))
        return f"T{max_index + 1:03d}"

    def _resolve_bundle_import_api(
        self,
        record: StrategyTemplateRecord,
        *,
        mode: str,
        selected_api_name: str,
    ) -> tuple[str, str]:
        available_profiles = set(self._credential_profiles.keys())
        current_api_name = self._current_credential_profile()
        normalized_mode = str(mode or "preserve").strip().lower()
        if normalized_mode == "current":
            if current_api_name:
                return current_api_name, f"全部改为当前 API：{current_api_name}"
            return "", "当前没有选中 API。"
        if normalized_mode == "selected":
            normalized_api = selected_api_name.strip()
            if normalized_api and normalized_api in available_profiles:
                return normalized_api, f"全部改为指定 API：{normalized_api}"
            return "", f"指定 API 不存在：{normalized_api or '-'}"
        return _resolve_import_api_profile(record.api_name, current_api_name, available_profiles)

    def _confirm_bundle_import_api_access(
        self,
        bundle: StrategyTemplateBundleImport,
        *,
        selection: dict[str, str],
        selected_items: tuple[StrategyTemplateBundleItem, ...],
        per_item_api_map: dict[int, str],
    ) -> bool:
        selected_mode = str(selection.get("mode", "preserve")).strip().lower()
        auto_start_enabled = _coerce_snapshot_bool(selection.get("auto_start"), False)
        target_items = [
            (index, item)
            for index, item in enumerate(bundle.items)
            if item in selected_items
        ]
        if not auto_start_enabled:
            target_items = target_items[:1]
        checked_profiles: set[str] = set()
        current_api_name = self._current_credential_profile().strip()
        for original_index, item in target_items:
            selected_api_name = (
                per_item_api_map.get(original_index, "")
                if selected_mode == "per_item"
                else str(selection.get("api_name", ""))
            )
            resolved_api_name, _ = self._resolve_bundle_import_api(
                item.record,
                mode="selected" if selected_mode == "per_item" else selected_mode,
                selected_api_name=selected_api_name,
            )
            if selected_mode in {"current", "selected", "per_item"} and not resolved_api_name:
                continue
            target_api_name = (resolved_api_name or item.record.api_name).strip()
            if not target_api_name or target_api_name in checked_profiles:
                continue
            checked_profiles.add(target_api_name)
            if not self._ensure_credential_profile_access(target_api_name, prompt=True):
                return False
        return True

    def _focus_first_session_for_traders(self, trader_ids: list[str]) -> bool:
        normalized_ids = {str(item or "").strip() for item in trader_ids if str(item or "").strip()}
        if not normalized_ids:
            return False
        running_filter = getattr(self, "running_session_filter", None)
        running_api_filter = getattr(self, "running_session_api_filter", None)
        if hasattr(running_filter, "set"):
            try:
                running_filter.set("交易员策略")
                if hasattr(running_api_filter, "set"):
                    running_api_filter.set(STRATEGY_BOOK_FILTER_ALL_API)
                self._refresh_running_session_summary()
                self._refresh_running_session_tree()
            except Exception:
                pass
        candidates = [
            session
            for session in self.sessions.values()
            if str(getattr(session, "trader_id", "") or "").strip() in normalized_ids
        ]
        if not candidates:
            return False
        preferred = sorted(
            candidates,
            key=lambda session: (
                1 if (session.engine.is_running or session.status in {"运行中", "停止中"}) else 0,
                session.started_at,
                session.session_id,
            ),
            reverse=True,
        )[0]
        self._focus_session_row(preferred.session_id)
        return True

    def _focus_first_running_session(self, session_ids: list[str], *, filter_label: str) -> bool:
        normalized_ids = {str(item or "").strip() for item in session_ids if str(item or "").strip()}
        if not normalized_ids:
            return False
        running_filter = getattr(self, "running_session_filter", None)
        running_api_filter = getattr(self, "running_session_api_filter", None)
        if hasattr(running_filter, "set"):
            try:
                running_filter.set(filter_label)
                if hasattr(running_api_filter, "set"):
                    running_api_filter.set(STRATEGY_BOOK_FILTER_ALL_API)
                self._refresh_running_session_summary()
                self._refresh_running_session_tree()
            except Exception:
                pass
        candidates = [session for session in self.sessions.values() if session.session_id in normalized_ids]
        if not candidates:
            return False
        preferred = sorted(
            candidates,
            key=lambda session: (
                1 if (session.engine.is_running or session.status in {"运行中", "停止中"}) else 0,
                session.started_at,
                session.session_id,
            ),
            reverse=True,
        )[0]
        self._focus_session_row(preferred.session_id)
        return True

    def import_strategy_template_bundle(self, source_path: Path | None = None) -> None:
        bundled_profiles_dir = Path(__file__).resolve().parent / "data"
        if source_path is None:
            source = filedialog.askopenfilename(
                parent=self.root,
                title="导入策略组合",
                initialdir=str(bundled_profiles_dir if bundled_profiles_dir.exists() else Path.cwd()),
                initialfile="best_parameter_bundle_v2.json",
                filetypes=(("JSON 文件", "*.json"), ("所有文件", "*.*")),
            )
            if not source:
                return
            source_path = Path(source)
        else:
            source_path = Path(source_path)
        try:
            payload = json.loads(source_path.read_text(encoding="utf-8-sig"))
        except Exception as exc:
            messagebox.showerror("导入失败", f"组合包解析失败：{exc}")
            return

        try:
            bundle = _strategy_template_bundle_from_payload(payload, default_package_name=source_path.stem)
            if bundle is None:
                single_record = _strategy_template_record_from_payload(payload)
                if single_record is None:
                    raise ValueError("文件既不是单策略模板，也不是策略组合包。")
                bundle = StrategyTemplateBundleImport(
                    package_name=source_path.stem or "单策略导入",
                    items=(StrategyTemplateBundleItem(record=single_record),),
                )
        except Exception as exc:
            messagebox.showerror("导入失败", str(exc))
            return

        current_api_name = self._current_credential_profile()
        available_profiles = tuple(sorted(str(name).strip() for name in self._credential_profiles.keys() if str(name).strip()))
        source_apis = tuple(
            sorted(
                {
                    record.record.api_name.strip()
                    for record in bundle.items
                    if record.record.api_name.strip()
                }
            )
        )
        dialog = StrategyBundleImportDialog(
            self.root,
            package_name=bundle.package_name,
            items=bundle.items,
            source_apis=source_apis,
            available_profiles=available_profiles,
            current_api_name=current_api_name,
            auto_start_default=bundle.auto_start_on_import,
        )
        selection = dialog.result_payload
        if not selection:
            return
        selected_indices_raw = str(selection.get("selected_indices", "") or "").strip()
        selected_indices = {
            int(item)
            for item in selected_indices_raw.split(",")
            if str(item).strip().isdigit()
        }
        selected_items = tuple(
            item for index, item in enumerate(bundle.items) if not selected_indices or index in selected_indices
        )
        if not selected_items:
            messagebox.showinfo("提示", "这次没有选中任何策略。")
            return
        per_item_api_map_raw = str(selection.get("per_item_api_map", "") or "").strip()
        per_item_api_map: dict[int, str] = {}
        if per_item_api_map_raw:
            for chunk in per_item_api_map_raw.split(";"):
                left, sep, right = chunk.partition("=")
                if not sep:
                    continue
                if not left.strip().isdigit():
                    continue
                api_name = right.strip()
                if api_name:
                    per_item_api_map[int(left.strip())] = api_name
        per_item_chase_map_raw = str(selection.get("per_item_chase_map", "") or "").strip()
        per_item_chase_map: dict[int, bool] = {}
        if per_item_chase_map_raw:
            for chunk in per_item_chase_map_raw.split(";"):
                left, sep, right = chunk.partition("=")
                if not sep or not left.strip().isdigit():
                    continue
                per_item_chase_map[int(left.strip())] = _coerce_snapshot_bool(right.strip(), False)
        per_item_risk_map_raw = str(selection.get("per_item_risk_map", "") or "").strip()
        per_item_risk_map: dict[int, Decimal] = {}
        if per_item_risk_map_raw:
            for chunk in per_item_risk_map_raw.split(";"):
                left, sep, right = chunk.partition("=")
                if not sep or not left.strip().isdigit():
                    continue
                risk_text = right.strip()
                if not risk_text:
                    continue
                try:
                    risk_amount = Decimal(risk_text)
                except InvalidOperation:
                    continue
                if risk_amount <= 0:
                    continue
                per_item_risk_map[int(left.strip())] = risk_amount
        if not self._confirm_bundle_import_api_access(
            bundle,
            selection=selection,
            selected_items=selected_items,
            per_item_api_map=per_item_api_map,
        ):
            return

        imported_labels: list[str] = []
        started_session_ids: list[str] = []
        skipped_summaries: list[str] = []
        start_failed_summaries: list[str] = []
        api_notes: list[str] = []
        api_summary_counts: dict[str, dict[str, int]] = {}

        def _record_api_outcome(api_name: str, outcome: str) -> None:
            normalized_api = (api_name or "-").strip() or "-"
            stats = api_summary_counts.setdefault(
                normalized_api,
                {"started": 0, "applied": 0, "skipped": 0, "failed": 0},
            )
            stats[outcome] = stats.get(outcome, 0) + 1

        def _apply_bundle_import_overrides(item: StrategyTemplateBundleItem, *, item_index: int):
            resolved_config = item.record.config
            selected_risk_amount = per_item_risk_map.get(item_index)
            if selected_risk_amount is not None:
                resolved_config = replace(
                    resolved_config,
                    risk_amount=selected_risk_amount,
                    order_size=Decimal("0"),
                )
            has_risk_amount = resolved_config.risk_amount is not None and resolved_config.risk_amount > 0
            has_fixed_size = resolved_config.order_size is not None and resolved_config.order_size > 0
            if not has_risk_amount and not has_fixed_size and item.unit_quota > 0:
                resolved_config = replace(
                    resolved_config,
                    risk_amount=None,
                    order_size=item.unit_quota,
                )
            return replace(
                resolved_config,
                startup_chase_current_signal=(
                    per_item_chase_map.get(item_index, resolved_config.startup_chase_current_signal)
                    if supports_startup_chase_current_signal(item.record.strategy_id)
                    else False
                ),
            )

        auto_start_enabled = _coerce_snapshot_bool(selection.get("auto_start"), False)
        if auto_start_enabled:
            for original_index, item in enumerate(bundle.items):
                if item not in selected_items:
                    continue
                selected_mode = str(selection.get("mode", "preserve")).strip().lower()
                selected_api_name = (
                    per_item_api_map.get(original_index, "")
                    if selected_mode == "per_item"
                    else str(selection.get("api_name", ""))
                )
                resolved_api_name, api_note = self._resolve_bundle_import_api(
                    item.record,
                    mode="selected" if selected_mode == "per_item" else selected_mode,
                    selected_api_name=selected_api_name,
                )
                if selected_mode == "per_item" and selected_api_name:
                    api_note = f"逐条指定 API：{item.record.strategy_name or item.record.strategy_id} -> {selected_api_name}"
                if api_note and api_note not in api_notes:
                    api_notes.append(api_note)
                if selected_mode in {"current", "selected", "per_item"} and not resolved_api_name:
                    skipped_summaries.append(f"{item.record.strategy_name or item.record.strategy_id} {item.record.symbol}：目标 API 不可用")
                    _record_api_outcome(selected_api_name or item.record.api_name, "skipped")
                    continue
                resolved_config = self._config_with_api_environment(
                    _apply_bundle_import_overrides(item, item_index=original_index),
                    resolved_api_name or item.record.api_name,
                )
                resolved_record = replace(
                    item.record,
                    api_name=resolved_api_name or item.record.api_name,
                    config=resolved_config,
                )
                try:
                    definition = self._resolve_strategy_template_definition(resolved_record)
                    credentials = self._credentials_for_profile_or_none(resolved_record.api_name)
                    if credentials is None:
                        raise ValueError(f"未找到 API：{resolved_record.api_name or '-'}")
                    notifier = self._build_notifier(resolved_record.config, resolved_record.api_name)
                    session_id = self._start_strategy_session(
                        definition=definition,
                        credentials=credentials,
                        config=resolved_record.config,
                        notifier=notifier,
                        api_name=resolved_record.api_name,
                        direction_label=resolved_record.direction_label or definition.default_signal_label,
                        run_mode_label=resolved_record.run_mode_label,
                        source_label=f"组合包 {bundle.package_name}",
                        select_session=False,
                        allow_duplicate_launch=False,
                    )
                except Exception as exc:
                    start_failed_summaries.append(
                        f"{resolved_record.strategy_name or resolved_record.strategy_id} {resolved_record.symbol}：{exc}"
                    )
                    _record_api_outcome(resolved_record.api_name, "failed")
                else:
                    imported_labels.append(f"{resolved_record.strategy_name or resolved_record.strategy_id} {resolved_record.symbol}")
                    started_session_ids.append(session_id)
                    _record_api_outcome(resolved_record.api_name, "started")
        else:
            first_item = selected_items[0] if selected_items else None
            if first_item is not None:
                first_index = next(
                    (index for index, item in enumerate(bundle.items) if item == first_item),
                    0,
                )
                selected_mode = str(selection.get("mode", "preserve")).strip().lower()
                selected_api_name = (
                    per_item_api_map.get(first_index, "")
                    if selected_mode == "per_item"
                    else str(selection.get("api_name", ""))
                )
                resolved_api_name, api_note = self._resolve_bundle_import_api(
                    first_item.record,
                    mode="selected" if selected_mode == "per_item" else selected_mode,
                    selected_api_name=selected_api_name,
                )
                if selected_mode == "per_item" and selected_api_name:
                    api_note = f"逐条指定 API：{first_item.record.strategy_name or first_item.record.strategy_id} -> {selected_api_name}"
                if api_note and api_note not in api_notes:
                    api_notes.append(api_note)
                if selected_mode in {"current", "selected", "per_item"} and not resolved_api_name:
                    skipped_summaries.append(f"{first_item.record.strategy_name or first_item.record.strategy_id} {first_item.record.symbol}：目标 API 不可用")
                    _record_api_outcome(selected_api_name or first_item.record.api_name, "skipped")
                else:
                    resolved_config = self._config_with_api_environment(
                        _apply_bundle_import_overrides(first_item, item_index=first_index),
                        resolved_api_name or first_item.record.api_name,
                    )
                    resolved_record = replace(
                        first_item.record,
                        api_name=resolved_api_name or first_item.record.api_name,
                        config=resolved_config,
                    )
                    try:
                        definition, applied_api, _ = self._apply_strategy_template_record(resolved_record)
                    except Exception as exc:
                        start_failed_summaries.append(
                            f"{resolved_record.strategy_name or resolved_record.strategy_id} {resolved_record.symbol}：{exc}"
                        )
                        _record_api_outcome(resolved_record.api_name, "failed")
                    else:
                        imported_labels.append(f"{definition.name} {resolved_record.symbol}")
                        if applied_api:
                            api_notes.append(f"首条已回填到启动区，当前 API：{applied_api}")
                        _record_api_outcome(applied_api or resolved_record.api_name, "applied")

        summary_lines = [
            f"组合包：{bundle.package_name}",
            f"组合条数：{len(selected_items)} / {len(bundle.items)} 条",
            (
                f"自动启动：已启动 {len(started_session_ids)} 条，策略会进入运行中列表"
                if auto_start_enabled
                else "自动启动：未启用，本次不会进入运行中列表，只会回填首条到启动区"
            ),
            f"跳过：{len(skipped_summaries)} 条",
            f"失败：{len(start_failed_summaries)} 条",
        ]
        risk_override_count = sum(
            1
            for index, item in enumerate(bundle.items)
            if item in selected_items and index in per_item_risk_map
        )
        if risk_override_count > 0:
            summary_lines.append(f"风险金覆盖：{risk_override_count} 条")
        if imported_labels:
            summary_lines.append(f"已处理：{', '.join(imported_labels[:5])}{' ...' if len(imported_labels) > 5 else ''}")
        if api_notes:
            summary_lines.append("")
            summary_lines.append("API 处理：")
            summary_lines.extend(f"- {text}" for text in api_notes[:3])
        if api_summary_counts:
            summary_lines.append("")
            summary_lines.append("按 API 汇总：")
            for api_name in sorted(api_summary_counts):
                stats = api_summary_counts[api_name]
                parts = []
                if stats.get("started", 0):
                    parts.append(f"启动 {stats['started']}")
                if stats.get("applied", 0):
                    parts.append(f"回填 {stats['applied']}")
                if stats.get("skipped", 0):
                    parts.append(f"跳过 {stats['skipped']}")
                if stats.get("failed", 0):
                    parts.append(f"失败 {stats['failed']}")
                summary_lines.append(f"- {api_name}：{' / '.join(parts) if parts else '0'}")
        quota_mapped_count = sum(
            1
            for index, item in enumerate(bundle.items)
            if item in selected_items
            and index not in per_item_risk_map
            if (item.record.config.risk_amount is None or item.record.config.risk_amount <= 0)
            and (item.record.config.order_size is None or item.record.config.order_size <= 0)
            and item.unit_quota > 0
        )
        if quota_mapped_count > 0:
            summary_lines.append("")
            summary_lines.append(f"仓位映射：{quota_mapped_count} 条策略已把组合包单次额度映射为普通策略固定数量。")
        if skipped_summaries:
            summary_lines.append("")
            summary_lines.append("跳过项：")
            summary_lines.extend(f"- {text}" for text in skipped_summaries[:5])
        if start_failed_summaries:
            summary_lines.append("")
            summary_lines.append("失败项：")
            summary_lines.extend(f"- {text}" for text in start_failed_summaries[:5])

        if started_session_ids:
            focused = self._focus_first_running_session(started_session_ids, filter_label="普通量化")
            summary_lines.append("")
            summary_lines.append(
                "运行中策略：已自动定位到首条已启动策略。"
                if focused
                else "运行中策略：策略已经启动，但当前未能自动定位，请手动查看运行中策略列表。"
            )
        elif not auto_start_enabled and imported_labels:
            summary_lines.append("")
            summary_lines.append("说明：这次没有勾选自动启动，所以策略不会进入运行中列表；本次只把首条回填到启动区。")

        detail_lines = [
            f"组合包：{bundle.package_name}",
            f"处理模式：{'自动启动并进入运行中列表' if auto_start_enabled else '仅回填首条到启动区，不进入运行中列表'}",
            f"选择条数：{len(selected_items)} / {len(bundle.items)}",
        ]
        if risk_override_count > 0:
            detail_lines.append(f"风险金覆盖：{risk_override_count} 条")
        if imported_labels:
            detail_lines.append("")
            detail_lines.append("已处理条目：")
            detail_lines.extend(f"- {text}" for text in imported_labels)
        if started_session_ids:
            detail_lines.append("")
            detail_lines.append("已启动会话：")
            detail_lines.extend(f"- {session_id}" for session_id in started_session_ids)
        if api_notes:
            detail_lines.append("")
            detail_lines.append("API 处理：")
            detail_lines.extend(f"- {text}" for text in api_notes)
        if api_summary_counts:
            detail_lines.append("")
            detail_lines.append("按 API 汇总：")
            for api_name in sorted(api_summary_counts):
                stats = api_summary_counts[api_name]
                parts = []
                if stats.get("started", 0):
                    parts.append(f"启动 {stats['started']}")
                if stats.get("applied", 0):
                    parts.append(f"回填 {stats['applied']}")
                if stats.get("skipped", 0):
                    parts.append(f"跳过 {stats['skipped']}")
                if stats.get("failed", 0):
                    parts.append(f"失败 {stats['failed']}")
                detail_lines.append(f"- {api_name}：{' / '.join(parts) if parts else '0'}")
        if quota_mapped_count > 0:
            detail_lines.append("")
            detail_lines.append("仓位映射：")
            detail_lines.append(f"- {quota_mapped_count} 条策略已把组合包单次额度映射为普通策略固定数量。")
        if skipped_summaries:
            detail_lines.append("")
            detail_lines.append("跳过项：")
            detail_lines.extend(f"- {text}" for text in skipped_summaries)
        if start_failed_summaries:
            detail_lines.append("")
            detail_lines.append("失败项：")
            detail_lines.extend(f"- {text}" for text in start_failed_summaries)
        if not imported_labels and not started_session_ids and not skipped_summaries and not start_failed_summaries:
            detail_lines.append("")
            detail_lines.append("说明：当前没有实际导入、回填或启动的条目。")

        _show_strategy_bundle_import_result_dialog(
            self.root,
            title="导入完成",
            summary_lines=summary_lines,
            detail_lines=detail_lines,
            warning=bool(skipped_summaries or start_failed_summaries or (not imported_labels and not started_session_ids)),
        )

    @staticmethod
    def _session_blocks_duplicate_launch(session: StrategySession) -> bool:
        return session.engine.is_running or session.status in {"运行中", "停止中"}

    @staticmethod
    def _format_duplicate_launch_block_message(session: StrategySession, *, imported: bool) -> str:
        headline = "已导入参数，但检测到重复策略：" if imported else "检测到重复策略启动："
        guidance = (
            "当前参数已经回填到启动区。\n如需复制参数开新策略，请先修改标的或切换 API 后再启动。"
            if imported
            else "当前已经存在同 API、同参数、同标的的策略会话。\n请先停止、恢复或清理原会话；如需复制参数开新策略，请先修改标的或切换 API 后再启动。"
        )
        return (
            f"{headline}\n\n"
            f"API：{session.api_name or '-'}\n"
            f"会话：{session.session_id}\n"
            f"状态：{session.display_status}\n"
            f"启动时间：{UiStrategySessionsMixin._format_session_started_at(session.started_at)}\n"
            f"标的：{session.symbol or '-'}\n\n"
            f"{guidance}"
        )

    def _find_duplicate_strategy_session(self, *, api_name: str, config: StrategyConfig) -> StrategySession | None:
        target_api_name = api_name.strip()
        for session in self.sessions.values():
            if session.api_name.strip() != target_api_name:
                continue
            if session.config != config:
                continue
            if not self._session_blocks_duplicate_launch(session):
                continue
            return session
        return None

    def _focus_session_row(self, session_id: str) -> None:
        if not self.session_tree.exists(session_id):
            return
        self.session_tree.selection_set(session_id)
        self.session_tree.focus(session_id)
        self._refresh_selected_session_details()

    def open_selected_strategy_live_chart(self) -> None:
        session = self._selected_session()
        if session is None:
            messagebox.showinfo("\u63d0\u793a", "\u8bf7\u5148\u5728\u8fd0\u884c\u4e2d\u7b56\u7565\u5217\u8868\u4e2d\u9009\u4e2d\u4e00\u6761\u7b56\u7565\u3002")
            return
        self.open_strategy_live_chart_window(session.session_id)

    def open_strategy_session_log(self, session_id: str) -> None:
        session = self.sessions.get(session_id)
        if session is None:
            messagebox.showwarning("\u63d0\u793a", "\u5f53\u524d\u4f1a\u8bdd\u5df2\u4e0d\u5b58\u5728\uff0c\u8bf7\u91cd\u65b0\u9009\u62e9\u3002", parent=self.root)
            return
        log_path = _coerce_log_file_path(session.log_file_path)
        if log_path is None:
            messagebox.showinfo("\u63d0\u793a", f"\u4f1a\u8bdd {session.session_id} \u8fd8\u6ca1\u6709\u72ec\u7acb\u65e5\u5fd7\u8def\u5f84\u3002", parent=self.root)
            return
        if not log_path.exists():
            messagebox.showerror("\u6253\u5f00\u5931\u8d25", f"\u65e5\u5fd7\u6587\u4ef6\u4e0d\u5b58\u5728\uff1a\\n{log_path}", parent=self.root)
            return
        startfile = getattr(os, "startfile", None)
        if not callable(startfile):
            messagebox.showerror("\u6253\u5f00\u5931\u8d25", "\u5f53\u524d\u7cfb\u7edf\u4e0d\u652f\u6301\u76f4\u63a5\u6253\u5f00\u65e5\u5fd7\u6587\u4ef6\u3002", parent=self.root)
            return
        startfile(str(log_path))
        self._enqueue_log(f"[\u4f1a\u8bdd {session.session_id}] \u5df2\u6253\u5f00\u72ec\u7acb\u65e5\u5fd7\uff1a{log_path}")

    def open_strategy_live_chart_window(self, session_id: str) -> None:
        session = self.sessions.get(session_id)
        if session is None:
            messagebox.showwarning("\u63d0\u793a", "\u5f53\u524d\u4f1a\u8bdd\u5df2\u4e0d\u5b58\u5728\uff0c\u8bf7\u91cd\u65b0\u9009\u62e9\u3002")
            return
        existing = self._strategy_live_chart_windows.get(session_id)
        if existing is not None and _widget_exists(existing.window):
            existing.window.focus_force()
            self._request_strategy_live_chart_refresh(session_id, immediate=True)
            return

        window = Toplevel(self.root)
        apply_window_icon(window)
        window.title(self._strategy_live_chart_window_title(session))
        apply_adaptive_window_geometry(
            window,
            width_ratio=0.76,
            height_ratio=0.7,
            min_width=1080,
            min_height=700,
            max_width=1760,
            max_height=1180,
        )
        window.transient(self.root)

        container = ttk.Frame(window, padding=12)
        container.pack(fill="both", expand=True)
        container.columnconfigure(0, weight=1)
        container.rowconfigure(1, weight=1)

        headline_text = StringVar(value=self._strategy_live_chart_headline(session))
        status_text = StringVar(value="\u6b63\u5728\u51c6\u5907\u5b9e\u65f6K\u7ebf\u56fe...")
        footer_text = StringVar(
            value=(
                f"\u53ea\u8bfb\u76d1\u63a7\u7a97\uff1a\u9ed8\u8ba4\u6bcf {DEFAULT_STRATEGY_LIVE_CHART_REFRESH_MS // 1000} \u79d2\u5237\u65b0\u4e00\u6b21\uff0c"
                "\u7a97\u53e3\u5173\u95ed\u540e\u81ea\u52a8\u505c\u6b62\u3002"
            )
        )

        header = ttk.Frame(container)
        header.grid(row=0, column=0, sticky="ew", pady=(0, 10))
        header.columnconfigure(0, weight=1)
        ttk.Label(
            header,
            textvariable=headline_text,
            font=("Microsoft YaHei UI", 11, "bold"),
            justify="left",
        ).grid(row=0, column=0, sticky="w")
        ttk.Label(
            header,
            textvariable=status_text,
            justify="left",
            wraplength=980,
        ).grid(row=1, column=0, sticky="w", pady=(6, 0))

        chart_frame = ttk.Frame(container)
        chart_frame.grid(row=1, column=0, sticky="nsew")
        chart_frame.columnconfigure(0, weight=1)
        chart_frame.rowconfigure(0, weight=1)
        canvas = Canvas(chart_frame, background="#ffffff", highlightthickness=0, width=1120, height=620)
        canvas.grid(row=0, column=0, sticky="nsew")

        footer = ttk.Frame(container)
        footer.grid(row=2, column=0, sticky="ew", pady=(8, 0))
        footer.columnconfigure(0, weight=1)
        ttk.Label(footer, textvariable=footer_text, justify="left", wraplength=980).grid(row=0, column=0, sticky="w")
        action_row = ttk.Frame(footer)
        action_row.grid(row=0, column=1, sticky="e")
        ttk.Button(
            action_row,
            text="\u7acb\u5373\u5237\u65b0",
            command=lambda target_session_id=session_id: self._request_strategy_live_chart_refresh(
                target_session_id, immediate=True
            ),
        ).grid(row=0, column=0, padx=(0, 6))
        ttk.Button(
            action_row,
            text="\u5173\u95ed",
            command=lambda target_session_id=session_id: self._close_strategy_live_chart_window(target_session_id),
        ).grid(row=0, column=1)

        state = StrategyLiveChartWindowState(
            session_id=session_id,
            window=window,
            canvas=canvas,
            headline_text=headline_text,
            status_text=status_text,
            footer_text=footer_text,
        )
        self._strategy_live_chart_windows[session_id] = state
        window.protocol("WM_DELETE_WINDOW", lambda target_session_id=session_id: self._close_strategy_live_chart_window(target_session_id))
        canvas.bind("<Configure>", lambda *_args, target_session_id=session_id: self._render_strategy_live_chart_window(target_session_id))
        canvas.bind(
            "<Motion>",
            lambda event, target_session_id=session_id: self._on_live_chart_hover(
                target_session_id,
                event.x,
                event.y,
                event.x_root,
                event.y_root,
            ),
        )
        canvas.bind("<Leave>", lambda *_args, target_session_id=session_id: self._on_live_chart_hover_leave(target_session_id))
        canvas.bind("<ButtonPress-1>", lambda event, target_session_id=session_id: self._on_live_chart_mouse_down(target_session_id, event.x, event.y))
        canvas.bind("<B1-Motion>", lambda event, target_session_id=session_id: self._on_live_chart_mouse_move(target_session_id, event.x, event.y))
        canvas.bind("<ButtonRelease-1>", lambda event, target_session_id=session_id: self._on_live_chart_mouse_up(target_session_id, event.x, event.y))
        self._render_strategy_live_chart_window(session_id)
        self._request_strategy_live_chart_refresh(session_id, immediate=True)

    def _strategy_live_chart_window_title(self, session: StrategySession) -> str:
        trade_inst_id = _session_trade_inst_id(session) or session.symbol
        return f"\u5b9e\u65f6K\u7ebf\u56fe - {session.session_id} {trade_inst_id}"

    def _set_live_chart_tool(self, session_id: str, tool: str) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None:
            return
        state.active_tool = tool
        if state.trade_status_text is not None:
            labels = {"line": "趋势线", "horizontal": "水平线", "stop": "止损线"}
            state.trade_status_text.set(f"当前工具：{labels.get(tool, '无')}。")

    def _clear_live_chart_annotations(self, session_id: str) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None:
            return
        state.line_annotations.clear()
        state.draft_line_start = None
        state.draft_line_current = None
        self._render_strategy_live_chart_window(session_id)
        if state.trade_status_text is not None:
            state.trade_status_text.set("已清空画线。")

    def _on_live_chart_mouse_down(self, session_id: str, x: float, y: float) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or state.active_tool == "none":
            return
        self._hide_strategy_live_chart_hover_tip(session_id)
        state.draft_line_start = (x, y)
        state.draft_line_current = (x, y)
        self._render_strategy_live_chart_window(session_id)

    def _on_live_chart_mouse_move(self, session_id: str, x: float, y: float) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or state.draft_line_start is None:
            return
        state.draft_line_current = (x, y)
        self._render_strategy_live_chart_window(session_id)

    def _on_live_chart_mouse_up(self, session_id: str, x: float, y: float) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or state.draft_line_start is None:
            return
        start = state.draft_line_start
        end = (x, y)
        color = "#1d4ed8"
        label = ""
        if state.active_tool == "stop":
            color = "#cf222e"
            label = "止损线"
        elif state.active_tool == "horizontal":
            end = (x, start[1])
            color = "#7c3aed"
            label = "水平线"
        else:
            label = "趋势线"
        state.line_annotations.append(
            LiveChartLineAnnotation(
                kind=state.active_tool,
                x1=start[0],
                y1=start[1],
                x2=end[0],
                y2=end[1],
                color=color,
                label=label,
            )
        )
        state.draft_line_start = None
        state.draft_line_current = None
        self._render_strategy_live_chart_window(session_id)
        if state.trade_status_text is not None:
            state.trade_status_text.set(f"已添加{label}。")

    def _draw_live_chart_annotations(self, state: StrategyLiveChartWindowState) -> None:
        self._draw_line_annotations(
            state.canvas,
            state.line_annotations,
            state.draft_line_start,
            state.draft_line_current,
        )

    def _show_strategy_live_chart_hover_tip(
        self,
        session_id: str,
        text: str,
        *,
        marker_key: str,
        x_root: int,
        y_root: int,
    ) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None:
            return
        if not text:
            self._hide_strategy_live_chart_hover_tip(session_id)
            return
        if state.hover_tip_window is None or not state.hover_tip_window.winfo_exists():
            window = Toplevel(self.root)
            window.withdraw()
            window.overrideredirect(True)
            window.attributes("-topmost", True)
            label = ttk.Label(window, text=text, padding=(8, 4), relief="solid", borderwidth=1, justify="left")
            label.pack()
            state.hover_tip_window = window
            state.hover_tip_label = label
        else:
            window = state.hover_tip_window
            label = state.hover_tip_label
            if label is not None:
                label.configure(text=text)
        state.hover_tip_marker_key = marker_key
        if state.hover_tip_window is None:
            return
        state.hover_tip_window.geometry(f"+{x_root + 12}+{y_root + 16}")
        state.hover_tip_window.deiconify()

    def _hide_strategy_live_chart_hover_tip(self, session_id: str, *, destroy: bool = False) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None:
            return
        window = state.hover_tip_window
        if window is not None and window.winfo_exists():
            if destroy:
                window.destroy()
            else:
                window.withdraw()
        if destroy:
            state.hover_tip_window = None
            state.hover_tip_label = None
        state.hover_tip_marker_key = ""

    def _resolve_daily_filter_hover_marker(
        self,
        session_id: str,
        x: float,
    ) -> StrategyLiveChartTimeMarker | None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or state.last_snapshot is None or not state.last_snapshot.candles:
            return None
        snapshot = state.last_snapshot
        markers = tuple(marker for marker in snapshot.time_markers if marker.key.startswith("daily-filter:"))
        if not markers:
            return None
        layout = compute_strategy_live_chart_layout(state.canvas, snapshot)
        if layout is None:
            return None
        if x < layout.left - 12 or x > layout.right + 12:
            return None
        best_marker: StrategyLiveChartTimeMarker | None = None
        best_distance: float | None = None
        for marker in markers:
            target_ms = marker.at.timestamp() * 1000
            closest_index = min(
                range(len(snapshot.candles)),
                key=lambda index: abs(snapshot.candles[index].ts - target_ms),
            )
            marker_x = layout_bar_index_to_x_center(layout, float(closest_index))
            distance = abs(marker_x - x)
            if best_distance is None or distance < best_distance:
                best_distance = distance
                best_marker = marker
        if best_distance is None or best_distance > 10:
            return None
        return best_marker

    def _daily_filter_hover_text(
        self,
        session: StrategySession,
        marker: StrategyLiveChartTimeMarker,
    ) -> str:
        config_summary = session.config.daily_filter_summary()
        effective_at = marker.at.strftime("%Y-%m-%d %H:%M")
        return (
            f"{config_summary}\n"
            f"边界：{marker.label} @ {effective_at}\n"
            "说明：从这个时间点开始，只能读取新切换后的上一根已收盘日线。"
        )

    def _on_live_chart_hover(
        self,
        session_id: str,
        x: float,
        y: float,
        x_root: int,
        y_root: int,
    ) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or state.draft_line_start is not None:
            self._hide_strategy_live_chart_hover_tip(session_id)
            return
        session = self.sessions.get(session_id)
        if session is None or not session.config.uses_daily_filter():
            self._hide_strategy_live_chart_hover_tip(session_id)
            return
        marker = self._resolve_daily_filter_hover_marker(session_id, x)
        if marker is None:
            self._hide_strategy_live_chart_hover_tip(session_id)
            return
        self._show_strategy_live_chart_hover_tip(
            session_id,
            self._daily_filter_hover_text(session, marker),
            marker_key=marker.key,
            x_root=x_root,
            y_root=y_root,
        )

    def _on_live_chart_hover_leave(self, session_id: str) -> None:
        self._hide_strategy_live_chart_hover_tip(session_id)

    def _draw_line_annotations(
        self,
        canvas: Canvas,
        annotations: list[LiveChartLineAnnotation],
        draft_start: tuple[float, float] | None,
        draft_current: tuple[float, float] | None,
    ) -> None:
        canvas.delete("line_anno")
        for item in annotations:
            canvas.create_line(item.x1, item.y1, item.x2, item.y2, fill=item.color, width=2, tags=("line_anno",))
            if item.label:
                canvas.create_text(
                    item.x2 + 4,
                    item.y2 - 4,
                    anchor="sw",
                    text=item.label,
                    fill=item.color,
                    font=("Microsoft YaHei UI", 9),
                    tags=("line_anno",),
                )
        if draft_start is not None and draft_current is not None:
            x1, y1 = draft_start
            x2, y2 = draft_current
            canvas.create_line(x1, y1, x2, y2, fill="#6b7280", width=1, dash=(4, 3), tags=("line_anno",))

    def _live_chart_stop_price_from_annotation(self, state: StrategyLiveChartWindowState) -> Decimal | None:
        snapshot = state.last_snapshot
        if snapshot is None or not snapshot.candles:
            return None
        low, high = strategy_live_chart_price_bounds(snapshot)
        canvas_height = max(state.canvas.winfo_height(), 1)
        top = 26
        bottom = max(canvas_height - 44, top + 1)
        chart_height = max(bottom - top, 1)
        stop_lines = [line for line in state.line_annotations if line.kind == "stop"]
        if not stop_lines:
            return None
        y = stop_lines[-1].y1
        ratio = min(max((y - top) / chart_height, 0.0), 1.0)
        return high - (high - low) * Decimal(str(ratio))

    def _resolve_live_chart_trade_reference_price(self, state: StrategyLiveChartWindowState) -> Decimal | None:
        snapshot = state.last_snapshot
        if snapshot is None or not snapshot.candles:
            return None
        basis = state.trade_price_basis.get() if state.trade_price_basis is not None else "最新价格"
        if basis == "最新价格":
            return snapshot.latest_price or snapshot.candles[-1].close
        if basis == "上一根K线" and len(snapshot.candles) >= 2:
            return snapshot.candles[-2].close
        return snapshot.candles[-1].close

    def _resolve_live_chart_trade_stop_price(
        self,
        state: StrategyLiveChartWindowState,
        entry_price: Decimal,
        direction: str,
    ) -> Decimal | None:
        snapshot = state.last_snapshot
        if snapshot is None or not snapshot.candles:
            return None
        stop_basis = state.trade_stop_basis.get() if state.trade_stop_basis is not None else "上一根ATR"
        is_long = direction == "long"
        if stop_basis == "止损线":
            return self._live_chart_stop_price_from_annotation(state)
        if stop_basis == "前三根高低" and len(snapshot.candles) >= 3:
            window = snapshot.candles[-3:]
            return min(item.low for item in window) if is_long else max(item.high for item in window)
        if len(snapshot.candles) < 12:
            return None
        atr_values = atr(list(snapshot.candles), 10)
        if not atr_values or atr_values[-1] is None or atr_values[-1] <= 0:
            return None
        atr_value = atr_values[-1]
        return entry_price - atr_value if is_long else entry_price + atr_value

    def _strategy_chart_line_trade_log_prefix(self, session_id: str, inst_id: str = "") -> str:
        """实盘图划线交易主日志前缀，与 `_make_session_logger` 形态一致：``[api] [sid 划线交易 标的]``。"""
        sess = self.sessions.get(session_id)
        api = (getattr(sess, "api_name", None) or "").strip() if sess is not None else ""
        sym = (inst_id or "").strip()
        if not sym and sess is not None:
            sym = (_session_trade_inst_id(sess) or getattr(sess, "symbol", "") or "").strip()
        core = f"{session_id} 划线交易 {sym}".strip() if sym else f"{session_id} 划线交易"
        return f"[{api}] [{core}]" if api else f"[{core}]"

    def _submit_live_chart_trade(self, session_id: str, direction: str) -> None:
        session = self.sessions.get(session_id)
        state = self._strategy_live_chart_windows.get(session_id)
        if session is None or state is None:
            return
        credentials = self._credentials_for_profile_or_none(session.api_name)
        if credentials is None:
            if state.trade_status_text is not None:
                state.trade_status_text.set("缺少 API 凭证，无法下单。")
            return
        trade_inst_id = _session_trade_inst_id(session) or session.symbol
        try:
            instrument = self.client.get_instrument(trade_inst_id)
        except Exception as exc:
            if state.trade_status_text is not None:
                state.trade_status_text.set(f"读取标的失败：{exc}")
            return
        entry_price = self._resolve_live_chart_trade_reference_price(state)
        if entry_price is None or entry_price <= 0:
            if state.trade_status_text is not None:
                state.trade_status_text.set("无法计算开仓价。")
            return
        stop_price = self._resolve_live_chart_trade_stop_price(state, entry_price, direction)
        if stop_price is None or stop_price <= 0 or stop_price == entry_price:
            if state.trade_status_text is not None:
                state.trade_status_text.set("止损价无效，请检查止损基准。")
            return

        config = replace(session.config)
        risk_mode = state.trade_risk_mode.get() if state.trade_risk_mode is not None else "以损定量"
        if risk_mode == "固定张数":
            fixed_size = _parse_decimal_or_none(state.trade_fixed_size.get() if state.trade_fixed_size is not None else "")
            if fixed_size is None or fixed_size <= 0:
                if state.trade_status_text is not None:
                    state.trade_status_text.set("固定张数无效。")
                return
            size = fixed_size
            config = replace(config, order_size=fixed_size, risk_amount=None)
        else:
            risk_amount = _parse_decimal_or_none(state.trade_risk_amount.get() if state.trade_risk_amount is not None else "")
            if risk_amount is None or risk_amount <= 0:
                if state.trade_status_text is not None:
                    state.trade_status_text.set("风险金无效。")
                return
            config = replace(config, risk_amount=risk_amount, order_size=None)
            try:
                size = determine_order_size(
                    instrument=instrument,
                    config=config,
                    entry_price=entry_price,
                    stop_loss=stop_price,
                    risk_price_compatible=True,
                )
            except Exception as exc:
                if state.trade_status_text is not None:
                    state.trade_status_text.set(f"以损定量失败：{exc}")
                return

        side = "buy" if direction == "long" else "sell"
        pos_side = resolve_open_pos_side(config, side)
        order_mode = state.trade_order_mode.get() if state.trade_order_mode is not None else "限价挂单"
        cl_ord_id = with_custom_order_id_prefix(f"lt{session.session_id.lower()}{datetime.utcnow().strftime('%m%d%H%M%S%f')[-12:]}")
        try:
            if order_mode == "对手价":
                result = self.client.place_aggressive_limit_order(
                    credentials,
                    config,
                    instrument,
                    side=side,
                    size=size,
                    pos_side=pos_side,
                    cl_ord_id=cl_ord_id,
                )
            else:
                result = self.client.place_simple_order(
                    credentials,
                    config,
                    inst_id=instrument.inst_id,
                    side=side,
                    size=size,
                    ord_type="limit",
                    pos_side=pos_side,
                    price=entry_price,
                    cl_ord_id=cl_ord_id,
                )
        except Exception as exc:
            if state.trade_status_text is not None:
                state.trade_status_text.set(f"下单失败：{exc}")
            return

        if state.trade_status_text is not None:
            state.trade_status_text.set(
                f"已提交{('多' if direction == 'long' else '空')}单 | ordId={result.ord_id or '-'} | size={format_decimal(size)}"
            )
        lt_pre = self._strategy_chart_line_trade_log_prefix(session.session_id, instrument.inst_id)
        self._enqueue_log(
            f"{lt_pre} 已下单 | 方向={direction.upper()} | 标的={instrument.inst_id} | "
            f"开仓价={format_decimal(entry_price)} | 止损={format_decimal(stop_price)} | 数量={format_decimal(size)} | ordId={result.ord_id or '-'}"
        )
        threading.Thread(
            target=self._line_trade_post_entry_worker,
            args=(
                session,
                credentials,
                config,
                instrument,
                result.ord_id or "",
                cl_ord_id,
                side,
                pos_side,
                size,
                entry_price,
                stop_price,
            ),
            daemon=True,
        ).start()

    def _line_trade_post_entry_worker(
        self,
        session: StrategySession,
        credentials: Credentials,
        config: StrategyConfig,
        instrument: Instrument,
        ord_id: str,
        cl_ord_id: str,
        side: str,
        pos_side: str | None,
        size: Decimal,
        entry_price: Decimal,
        stop_price: Decimal,
    ) -> None:
        try:
            if ord_id:
                for _ in range(40):
                    status = self.client.get_order(credentials, config, inst_id=instrument.inst_id, ord_id=ord_id, cl_ord_id=cl_ord_id)
                    if status.state in {"filled", "partially_filled"}:
                        fill_price = status.avg_price or status.price or entry_price
                        fill_size = status.filled_size if status.filled_size and status.filled_size > 0 else size
                        self.root.after(
                            0,
                            lambda sid=session.session_id: self._mark_line_trade_started(
                                sid,
                                instrument=instrument,
                                side=side,
                                pos_side=pos_side,
                                size=fill_size,
                                entry_price=fill_price,
                                stop_price=stop_price,
                                credentials=credentials,
                                config=config,
                                ord_id=ord_id,
                                cl_ord_id=cl_ord_id,
                            ),
                        )
                        return
                    if status.state in {"canceled", "order_failed"}:
                        self.root.after(0, lambda sid=session.session_id, st=status.state: self._mark_line_trade_status(sid, f"委托结束：{st}"))
                        return
                    threading.Event().wait(1.0)
                self.root.after(0, lambda sid=session.session_id: self._mark_line_trade_status(sid, "委托未成交，等待手动处理。"))
                return
            self.root.after(0, lambda sid=session.session_id: self._mark_line_trade_status(sid, "委托缺少订单号，无法追踪。"))
        except Exception as exc:
            self.root.after(0, lambda sid=session.session_id, msg=str(exc): self._mark_line_trade_status(sid, f"委托追踪失败：{msg}"))

    def _mark_line_trade_status(self, session_id: str, text: str) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is not None and state.trade_status_text is not None:
            state.trade_status_text.set(text)
        lt_pre = self._strategy_chart_line_trade_log_prefix(session_id)
        self._enqueue_log(f"{lt_pre} {text}")

    def _mark_line_trade_started(
        self,
        session_id: str,
        *,
        instrument: Instrument,
        side: str,
        pos_side: str | None,
        size: Decimal,
        entry_price: Decimal,
        stop_price: Decimal,
        credentials: Credentials,
        config: StrategyConfig,
        ord_id: str,
        cl_ord_id: str,
    ) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is not None and state.trade_status_text is not None:
            state.trade_status_text.set(
                f"已成交，启动动态管理 | entry={format_decimal(entry_price)} stop={format_decimal(stop_price)}"
            )
        lt_pre = self._strategy_chart_line_trade_log_prefix(session_id, instrument.inst_id)
        self._enqueue_log(
            f"{lt_pre} 已成交 | ordId={ord_id or '-'} | side={side} | entry={format_decimal(entry_price)} | stop={format_decimal(stop_price)}"
        )
        direction = "long" if side == "buy" else "short"
        risk_per_unit = abs(entry_price - stop_price)
        take_profit = entry_price + (risk_per_unit * Decimal("4")) if direction == "long" else entry_price - (risk_per_unit * Decimal("4"))
        protection = ProtectionPlan(
            trigger_inst_id=instrument.inst_id,
            trigger_price_type=config.tp_sl_trigger_type,
            take_profit=take_profit,
            stop_loss=stop_price,
            entry_reference=entry_price,
            atr_value=risk_per_unit,
            direction=direction,
            candle_ts=int(time.time() * 1000),
        )
        sess = self.sessions.get(session_id)
        chart_line_logger = self._make_session_logger(
            session_id,
            "划线交易",
            instrument.inst_id,
            api_name=(sess.api_name if sess else "") or "",
            log_file_path=(sess.log_file_path if sess else None),
        )
        engine = StrategyEngine(
            self.client,
            chart_line_logger,
            market_data_hub=self.market_data_hub,
            notifier=self._build_notifier(config, (sess.api_name if sess else "") or None),
            strategy_name="划线交易",
            session_id=session_id,
            direction_label="只做多" if direction == "long" else "只做空",
            run_mode_label="交易并下单",
            trader_id="LINE",
            api_name=(sess.api_name if sess else "") or "",
        )
        position = FilledPosition(
            ord_id=ord_id or cl_ord_id,
            cl_ord_id=cl_ord_id,
            inst_id=instrument.inst_id,
            side=side,  # type: ignore[arg-type]
            close_side="sell" if side == "buy" else "buy",  # type: ignore[arg-type]
            pos_side=pos_side,  # type: ignore[arg-type]
            size=size,
            entry_price=entry_price,
            entry_ts=int(time.time() * 1000),
        )
        threading.Thread(
            target=lambda: engine._monitor_local_exit_v2(credentials, config, instrument, position, protection),
            daemon=True,
        ).start()




    def _strategy_live_chart_headline(self, session: StrategySession) -> str:
        trade_inst_id = _session_trade_inst_id(session) or session.symbol
        headline = (
            f"{session.session_id} | {session.strategy_name} | {trade_inst_id} | "
            f"周期 {session.config.bar} | API {session.api_name} | 模式 {session.run_mode_label}"
        )
        if session.config.uses_daily_filter():
            headline = f"{headline} | {session.config.daily_filter_summary()}"
        return headline

    def _latest_strategy_trade_ledger_record(self, session: StrategySession) -> StrategyTradeLedgerRecord | None:
        matched = self._strategy_live_chart_ledger_records(session)
        if not matched:
            return None
        return max(matched, key=lambda item: (item.closed_at, item.record_id))

    def _strategy_live_chart_ledger_records(
        self,
        session: StrategySession,
    ) -> list[StrategyTradeLedgerRecord]:
        matched: list[StrategyTradeLedgerRecord] = []
        if session.history_record_id:
            matched = [
                item
                for item in self._strategy_trade_ledger_records
                if item.history_record_id == session.history_record_id
            ]
        if not matched:
            matched = [item for item in self._strategy_trade_ledger_records if item.session_id == session.session_id]
        # A restarted strategy receives a new history/session id, while the
        # stable strategy_group_id intentionally remains the same.  Keep the
        # previous settled rounds visible in the Net PnL dialog and live chart
        # after a restart without mixing other APIs or parameter sets.  Merge
        # this even when the current session already has trades; otherwise a
        # long-running session appears to have less history than a restart.
        strategy_group_id = str(getattr(session, "strategy_group_id", "") or "").strip()
        if strategy_group_id:
            group_records = [
                item
                for item in self._strategy_trade_ledger_records
                if item.strategy_group_id == strategy_group_id
            ]
            if group_records:
                records_by_id = {item.record_id: item for item in matched}
                records_by_id.update({item.record_id: item for item in group_records})
                matched = list(records_by_id.values())
        # A manual relaunch can legitimately have a changed parameter snapshot
        # (and therefore a different group id) while still being the same
        # API/instrument/strategy stream.  Include those settled historical
        # rows as well, and make their owning session visible in the dialog.
        api_name = str(getattr(session, "api_name", "") or "").strip().casefold()
        strategy_id = str(getattr(session, "strategy_id", "") or "").strip()
        symbol = str(_session_trade_inst_id(session) or getattr(session, "symbol", "") or "").strip().upper()
        direction_label = str(getattr(session, "direction_label", "") or "").strip()
        run_mode_label = str(getattr(session, "run_mode_label", "") or "").strip()
        if api_name and strategy_id and symbol:
            semantic_records = [
                item
                for item in self._strategy_trade_ledger_records
                if (
                    str(item.api_name or "").strip().casefold() == api_name
                    and str(item.strategy_id or "").strip() == strategy_id
                    and str(item.symbol or "").strip().upper() == symbol
                    and (not direction_label or str(item.direction_label or "").strip() == direction_label)
                    and (not run_mode_label or str(item.run_mode_label or "").strip() == run_mode_label)
                )
            ]
            if semantic_records:
                records_by_id = {item.record_id: item for item in matched}
                records_by_id.update({item.record_id: item for item in semantic_records})
                matched = list(records_by_id.values())
        matched.sort(
            key=lambda item: (
                item.opened_at or item.closed_at or datetime.min,
                item.closed_at or datetime.min,
                item.record_id,
            )
        )
        return matched

    def _strategy_live_chart_entry_context(
        self,
        session: StrategySession,
    ) -> tuple[Decimal | None, datetime | None]:
        trade = session.active_trade
        if trade is not None:
            return trade.entry_price, trade.opened_logged_at
        latest_ledger = self._latest_strategy_trade_ledger_record(session)
        if latest_ledger is None:
            return None, None
        return latest_ledger.entry_price, latest_ledger.opened_at

    def _session_display_financials(
        self,
        session: StrategySession,
    ) -> tuple[int, int, Decimal, Decimal, Decimal, Decimal, Decimal | None, str]:
        """Financials for the UI, using the same ledger scope as PnL details.

        Persisted session totals remain session-owned to keep historical reports
        and daily accounting free of cross-session double counting.  The running
        dashboard instead presents the strategy-chain scope used by its detail
        dialog, so a displayed number always opens to the same total.
        """
        records = self._strategy_live_chart_ledger_records(session)
        if not records:
            return (
                session.trade_count,
                session.win_count,
                session.gross_pnl_total,
                session.fee_total,
                session.funding_total,
                session.net_pnl_total,
                session.last_net_pnl,
                session.last_close_reason,
            )
        latest = max(records, key=lambda item: (item.closed_at or datetime.min, item.record_id))
        return (
            len(records),
            sum(1 for item in records if (item.net_pnl or Decimal("0")) > 0),
            sum(((item.gross_pnl or Decimal("0")) for item in records), Decimal("0")),
            sum((((item.entry_fee or Decimal("0")) + (item.exit_fee or Decimal("0"))) for item in records), Decimal("0")),
            sum(((item.funding_fee or Decimal("0")) for item in records), Decimal("0")),
            sum(((item.net_pnl or Decimal("0")) for item in records), Decimal("0")),
            latest.net_pnl,
            latest.close_reason,
        )

    @staticmethod
    def _strategy_live_chart_event_anchors(direction_label: str) -> tuple[str, str]:
        normalized = str(direction_label or "").strip().lower()
        if any(token in normalized for token in ("short", "sell", "空")):
            return "above", "below"
        if any(token in normalized for token in ("long", "buy", "多")):
            return "below", "above"
        return "", ""

    def _strategy_live_chart_event_time_markers(
        self,
        session: StrategySession,
        trade_inst_id: str,
    ) -> tuple[StrategyLiveChartTimeMarker, ...]:
        markers: list[StrategyLiveChartTimeMarker] = []
        trade = session.active_trade
        ledger_records = self._strategy_live_chart_ledger_records(session)
        latest_ledger = self._latest_strategy_trade_ledger_record(session)

        def label_with_price(action: str, at: datetime, price: Decimal | None) -> str:
            label = f"{action} {at.strftime('%m-%d %H:%M')}"
            return f"{label} | 价格={format_decimal(price)}" if price is not None else label

        def format_net_pnl(value: Decimal) -> str:
            rounded_value = value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            return f"{'+' if rounded_value > 0 else ''}{rounded_value:.2f}"

        for ledger in ledger_records:
            open_anchor, close_anchor = self._strategy_live_chart_event_anchors(ledger.direction_label)
            marker_direction = "short" if open_anchor == "above" else "long" if open_anchor == "below" else ""
            if ledger.opened_at is not None:
                markers.append(
                    StrategyLiveChartTimeMarker(
                        key=f"open:{ledger.record_id}",
                        label=label_with_price("开仓", ledger.opened_at, ledger.entry_price),
                        at=ledger.opened_at,
                        color="#6f42c1",
                        dash=(4, 3),
                        width=2,
                        vertical_anchor=open_anchor,
                        event="open",
                        price=ledger.entry_price,
                        direction=marker_direction,
                    )
                )
            if ledger.opened_at and ledger.closed_at and ledger.closed_at >= ledger.opened_at:
                close_label = label_with_price("平仓", ledger.closed_at, ledger.exit_price)
                if ledger.net_pnl is not None:
                    close_label = f"{close_label}\n本次盈亏={format_net_pnl(ledger.net_pnl)} USDT"
                markers.append(
                    StrategyLiveChartTimeMarker(
                        key=f"close:{ledger.record_id}",
                        label=close_label,
                        at=ledger.closed_at,
                        color="#cf222e",
                        dash=(6, 3),
                        width=2,
                        vertical_anchor=close_anchor,
                        event="close",
                        price=ledger.exit_price,
                        direction=marker_direction,
                        net_pnl=ledger.net_pnl,
                    )
                )

        has_open_marker = any(marker.key == "entry_time" or marker.key.startswith("open:") for marker in markers)
        if trade is not None and trade.opened_logged_at is not None and not has_open_marker:
            direction_label = str(getattr(session, "direction_label", "") or "")
            if latest_ledger is not None and not direction_label:
                direction_label = latest_ledger.direction_label
            open_anchor, _close_anchor = self._strategy_live_chart_event_anchors(direction_label)
            markers.append(
                StrategyLiveChartTimeMarker(
                    key="entry_time",
                    label=f"开仓 {trade.opened_logged_at.strftime('%m-%d %H:%M')}",
                    at=trade.opened_logged_at,
                    color="#6f42c1",
                    dash=(4, 3),
                    width=2,
                    vertical_anchor=open_anchor,
                    event="open",
                    price=trade.entry_price,
                    direction="short" if open_anchor == "above" else "long" if open_anchor == "below" else "",
                )
            )

        credentials = self._credentials_for_profile_or_none(session.api_name)
        if credentials is None:
            return tuple(markers)

        open_anchor = None
        if trade is not None and trade.opened_logged_at is not None:
            open_anchor = trade.opened_logged_at
        elif latest_ledger is not None and latest_ledger.opened_at is not None:
            open_anchor = latest_ledger.opened_at
        if open_anchor is None:
            return tuple(markers)
        close_anchor = None
        if trade is None and latest_ledger is not None and latest_ledger.closed_at is not None:
            close_anchor = latest_ledger.closed_at

        inst_type = infer_inst_type(trade_inst_id)
        inst_types = (inst_type,) if inst_type else ("SWAP", "FUTURES", "OPTION", "SPOT")
        try:
            fills = self.client.get_fills_history(
                credentials,
                environment=session.config.environment,
                inst_types=inst_types,
                limit=120,
            )
        except Exception:
            return tuple(markers)

        lower_ms = int((open_anchor - timedelta(minutes=2)).timestamp() * 1000)
        upper_ms = int((close_anchor + timedelta(minutes=2)).timestamp() * 1000) if close_anchor is not None else None
        relevant_fills = [
            item
            for item in fills
            if item.fill_time is not None
            and item.fill_time >= lower_ms
            and (upper_ms is None or item.fill_time <= upper_ms)
            and item.inst_id.strip().upper() == trade_inst_id.strip().upper()
        ]
        if not relevant_fills:
            return tuple(markers)
        relevant_fills.sort(key=lambda item: (item.fill_time or 0, item.trade_id or "", item.order_id or ""))

        entry_order_ids = {
            value.strip()
            for value in (
                trade.entry_order_id if trade is not None else "",
                latest_ledger.entry_order_id if latest_ledger is not None else "",
            )
            if str(value).strip()
        }
        close_order_ids = {
            value.strip()
            for value in (latest_ledger.exit_order_id if latest_ledger is not None else "",)
            if str(value).strip()
        }
        has_session_prefix_fill = any(
            _strategy_live_chart_fill_session_role(item, session) is not None for item in relevant_fills
        )
        if has_session_prefix_fill:
            session_owned_fills = [
                item
                for item in relevant_fills
                if str(item.order_id or "").strip() in entry_order_ids
                or str(item.order_id or "").strip() in close_order_ids
                or _strategy_live_chart_fill_belongs_to_session(item, session)
            ]
            if session_owned_fills:
                relevant_fills = session_owned_fills

        open_side = ""
        for fill in relevant_fills:
            order_id = str(fill.order_id or "").strip()
            fill_role = _strategy_live_chart_fill_session_role(fill, session)
            if ((order_id and order_id in entry_order_ids) or fill_role == "ent") and fill.side:
                open_side = str(fill.side).strip().lower()
                break
        if not open_side:
            open_side = str(relevant_fills[0].side or "").strip().lower()
        fill_open_anchor, fill_close_anchor = ("", "")
        if open_side == "sell":
            fill_open_anchor, fill_close_anchor = "above", "below"
        elif open_side == "buy":
            fill_open_anchor, fill_close_anchor = "below", "above"

        seen_events: set[str] = set()
        same_side_seen = 0
        close_marker_exists = any(marker.key.startswith("close:") for marker in markers)
        for fill in relevant_fills:
            fill_time = fill.fill_time
            side = str(fill.side or "").strip().lower()
            if fill_time is None or not side:
                continue
            order_id = str(fill.order_id or "").strip()
            fill_role = _strategy_live_chart_fill_session_role(fill, session)
            dedupe_key = order_id or f"{fill_time}:{side}"
            if dedupe_key in seen_events:
                continue
            seen_events.add(dedupe_key)
            event_at = datetime.fromtimestamp(fill_time / 1000)
            if side == open_side:
                if same_side_seen == 0:
                    same_side_seen += 1
                    continue
                same_side_seen += 1
                markers.append(
                    StrategyLiveChartTimeMarker(
                        key=f"add:{dedupe_key}",
                        label=f"加仓 {event_at.strftime('%m-%d %H:%M')}",
                        at=event_at,
                        color="#1d4ed8",
                        dash=(2, 2),
                        vertical_anchor=fill_open_anchor,
                    )
                )
                continue
            if (order_id and order_id in close_order_ids) or fill_role in {"exi", "slg"}:
                if close_marker_exists:
                    continue
                markers.append(
                    StrategyLiveChartTimeMarker(
                        key=f"close-order:{dedupe_key}",
                        label=f"平仓 {event_at.strftime('%m-%d %H:%M')}",
                        at=event_at,
                        color="#cf222e",
                        dash=(6, 3),
                        width=2,
                        vertical_anchor=fill_close_anchor,
                    )
                )
                close_marker_exists = True
                continue
            markers.append(
                StrategyLiveChartTimeMarker(
                    key=f"reduce:{dedupe_key}",
                    label=f"减仓 {event_at.strftime('%m-%d %H:%M')}",
                    at=event_at,
                    color="#d97706",
                    dash=(3, 3),
                    vertical_anchor=fill_close_anchor,
                )
            )
        return tuple(markers)

    @staticmethod
    def _strategy_live_chart_daily_filter_time_markers(
        session: StrategySession,
        candles: list[Candle] | tuple[Candle, ...],
    ) -> tuple[StrategyLiveChartTimeMarker, ...]:
        if not session.config.uses_daily_filter():
            return ()
        return _build_daily_filter_boundary_time_markers(
            candles,
            boundary=str(session.config.daily_filter_boundary),
            key_prefix=f"daily-filter:{session.session_id}",
        )

    def _close_strategy_live_chart_window(self, session_id: str) -> None:
        state = self._strategy_live_chart_windows.pop(session_id, None)
        if state is None:
            return
        if state.refresh_job is not None:
            try:
                self.root.after_cancel(state.refresh_job)
            except TclError:
                pass
            state.refresh_job = None
        if state.hover_tip_window is not None and state.hover_tip_window.winfo_exists():
            state.hover_tip_window.destroy()
        state.hover_tip_window = None
        state.hover_tip_label = None
        state.hover_tip_marker_key = ""
        if _widget_exists(state.window):
            state.window.destroy()

    def _close_all_strategy_live_chart_windows(self) -> None:
        for session_id in tuple(self._strategy_live_chart_windows):
            self._close_strategy_live_chart_window(session_id)

    def _request_strategy_live_chart_refresh(self, session_id: str, *, immediate: bool = False) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or not _widget_exists(state.window):
            return
        if state.refresh_job is not None:
            try:
                self.root.after_cancel(state.refresh_job)
            except TclError:
                pass
            state.refresh_job = None
        delay = 0 if immediate else DEFAULT_STRATEGY_LIVE_CHART_REFRESH_MS
        state.refresh_job = self.root.after(delay, lambda target_session_id=session_id: self._run_strategy_live_chart_refresh(target_session_id))

    def _run_strategy_live_chart_refresh(self, session_id: str) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or not _widget_exists(state.window):
            return
        state.refresh_job = None
        if state.refresh_inflight:
            self._request_strategy_live_chart_refresh(session_id, immediate=False)
            return
        session = self.sessions.get(session_id)
        if session is not None:
            state.headline_text.set(self._strategy_live_chart_headline(session))
            state.status_text.set(f"\u72b6\u6001 {session.display_status} | \u6b63\u5728\u5237\u65b0\u5b9e\u65f6K\u7ebf\u56fe...")
        state.refresh_inflight = True
        threading.Thread(target=self._refresh_strategy_live_chart_worker, args=(session_id,), daemon=True).start()

    def _refresh_strategy_live_chart_worker(self, session_id: str) -> None:
        session = self.sessions.get(session_id)
        if session is None:
            self.root.after(0, lambda target_session_id=session_id: self._apply_strategy_live_chart_missing_session(target_session_id))
            return

        trade_inst_id = _session_trade_inst_id(session) or session.symbol.strip().upper()
        if not trade_inst_id:
            self.root.after(
                0,
                lambda target_session_id=session_id: self._apply_strategy_live_chart_error(
                    target_session_id, "\u7f3a\u5c11\u53ef\u67e5\u8be2\u7684\u4ea4\u6613\u6807\u7684\u3002"
                ),
            )
            return

        try:
            candles = self.client.get_candles(
                trade_inst_id,
                session.config.bar,
                limit=DEFAULT_STRATEGY_LIVE_CHART_CANDLE_LIMIT,
            )
        except Exception as exc:
            self.root.after(
                0,
                lambda target_session_id=session_id, message=str(exc): self._apply_strategy_live_chart_error(
                    target_session_id, message
                ),
            )
            return

        pending_entry_prices = self._strategy_live_chart_pending_entry_prices(session)
        position_avg_price, position_refreshed_at = self._strategy_live_chart_position_avg_price(session)
        live_pnl, live_pnl_refreshed_at = self._session_live_pnl_snapshot(session)
        stop_price = self._strategy_live_chart_stop_price(session)
        entry_price, entry_time = self._strategy_live_chart_entry_context(session)
        if session.active_trade is None:
            entry_time = None
        time_markers = self._strategy_live_chart_event_time_markers(session, trade_inst_id)
        time_markers = (
            *time_markers,
            *self._strategy_live_chart_daily_filter_time_markers(session, candles),
        )
        chart_refreshed_at = datetime.now()
        snapshot = build_strategy_live_chart_snapshot(
            session_id=session.session_id,
            candles=candles,
            ema_period=session.config.ema_period,
            ema_type=session.config.resolved_ema_type(),
            trend_ema_period=session.config.trend_ema_period,
            trend_ema_type=session.config.resolved_trend_ema_type(),
            reference_ema_period=session.config.resolved_entry_reference_ema_period(),
            reference_ema_type=session.config.resolved_entry_reference_ema_type(),
            pending_entry_prices=pending_entry_prices,
            entry_price=entry_price,
            entry_time=entry_time,
            time_markers=time_markers,
            position_avg_price=position_avg_price,
            stop_price=stop_price,
            latest_price=candles[-1].close if candles else None,
            note=self._strategy_live_chart_canvas_note(
                pending_entry_count=len(pending_entry_prices),
                position_refreshed_at=position_refreshed_at,
                live_pnl_refreshed_at=live_pnl_refreshed_at,
                stop_price=stop_price,
            ),
        )
        status_text = self._strategy_live_chart_status_text(
            session,
            live_pnl=live_pnl,
            pending_entry_count=len(pending_entry_prices),
            has_position=position_avg_price is not None or entry_price is not None,
            stop_price=stop_price,
        )
        footer_text = self._strategy_live_chart_footer_text(
            session=session,
            trade_inst_id=trade_inst_id,
            chart_refreshed_at=chart_refreshed_at,
            position_refreshed_at=position_refreshed_at,
            live_pnl_refreshed_at=live_pnl_refreshed_at,
            candle_count=len(candles),
            latest_candle_confirmed=bool(candles[-1].confirmed) if candles else True,
        )
        self.root.after(
            0,
            lambda target_session_id=session_id, chart_snapshot=snapshot, status_line=status_text, footer_line=footer_text: self._apply_strategy_live_chart_snapshot(
                target_session_id,
                chart_snapshot,
                status_line,
                footer_line,
            ),
        )

    def _apply_strategy_live_chart_snapshot(
        self,
        session_id: str,
        snapshot: StrategyLiveChartSnapshot,
        status_text: str,
        footer_text: str,
    ) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or not _widget_exists(state.window):
            return
        session = self.sessions.get(session_id)
        state.refresh_inflight = False
        state.last_snapshot = snapshot
        if session is not None:
            state.window.title(self._strategy_live_chart_window_title(session))
            state.headline_text.set(self._strategy_live_chart_headline(session))
        state.status_text.set(status_text)
        state.footer_text.set(footer_text)
        self._render_strategy_live_chart_window(session_id)
        if session is not None:
            self._request_strategy_live_chart_refresh(session_id, immediate=False)

    def _apply_strategy_live_chart_missing_session(self, session_id: str) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or not _widget_exists(state.window):
            return
        state.refresh_inflight = False
        state.status_text.set("\u4f1a\u8bdd\u5df2\u4ece\u8fd0\u884c\u5217\u8868\u79fb\u9664\uff0c\u56fe\u7a97\u505c\u6b62\u81ea\u52a8\u5237\u65b0\u3002")
        state.footer_text.set("\u5982\u5df2\u6e05\u7a7a\u505c\u6b62\u7b56\u7565\uff0c\u53ef\u76f4\u63a5\u5173\u95ed\u8fd9\u4e2a\u56fe\u7a97\u3002")

    def _apply_strategy_live_chart_error(self, session_id: str, message: str) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or not _widget_exists(state.window):
            return
        state.refresh_inflight = False
        friendly_message = _format_network_error_message(message)
        if state.last_snapshot is None:
            state.last_snapshot = StrategyLiveChartSnapshot(
                session_id=session_id,
                candles=(),
                note=friendly_message,
            )
            self._render_strategy_live_chart_window(session_id)
            state.status_text.set(f"\u5b9e\u65f6K\u7ebf\u56fe\u8bfb\u53d6\u5931\u8d25\uff1a{friendly_message}")
        else:
            state.status_text.set(f"\u5b9e\u65f6K\u7ebf\u56fe\u5237\u65b0\u5931\u8d25\uff0c\u7ee7\u7eed\u663e\u793a\u4e0a\u4e00\u5f20\u56fe\uff1a{friendly_message}")
        state.footer_text.set(
            f"\u5c06\u4e8e {DEFAULT_STRATEGY_LIVE_CHART_REFRESH_MS // 1000} \u79d2\u540e\u81ea\u52a8\u91cd\u8bd5\u3002"
        )
        self._request_strategy_live_chart_refresh(session_id, immediate=False)

    def _render_strategy_live_chart_window(self, session_id: str) -> None:
        state = self._strategy_live_chart_windows.get(session_id)
        if state is None or not _widget_exists(state.canvas):
            return
        snapshot = state.last_snapshot
        if snapshot is None:
            snapshot = StrategyLiveChartSnapshot(
                session_id=session_id,
                candles=(),
                note="\u6b63\u5728\u52a0\u8f7dK\u7ebf\u6570\u636e...",
            )
        render_strategy_live_chart(state.canvas, snapshot)
        self._draw_live_chart_annotations(state)

    def _strategy_live_chart_pending_entry_prices(self, session: StrategySession) -> tuple[Decimal, ...]:
        prices: list[Decimal] = []
        seen: set[Decimal] = set()
        for item in self._latest_pending_orders:
            if _trade_order_session_role(item, session) != "ent":
                continue
            for candidate in (item.price, item.order_price, item.trigger_price):
                if candidate is None or candidate in seen:
                    continue
                seen.add(candidate)
                prices.append(candidate)
                break
        return tuple(prices)

    def _strategy_live_chart_stop_price(self, session: StrategySession) -> Decimal | None:
        active_trade = session.active_trade
        if active_trade is not None and active_trade.current_stop_price is not None:
            return active_trade.current_stop_price
        for item in self._latest_pending_orders:
            if _trade_order_session_role(item, session) != "slg":
                continue
            for candidate in (
                item.stop_loss_trigger_price,
                item.trigger_price,
                item.stop_loss_order_price,
                item.order_price,
            ):
                if candidate is not None:
                    return candidate
        return None

    def _strategy_live_chart_position_avg_price(self, session: StrategySession) -> tuple[Decimal | None, datetime | None]:
        snapshot = self._positions_snapshot_for_session(session)
        if snapshot is None:
            return None, None
        positions = [
            position
            for position in snapshot.positions
            if (
                position.position != 0
                and position.avg_price is not None
                and _position_matches_session_live_pnl(
                    position,
                    trade_inst_id=_session_trade_inst_id(session),
                    expected_sides=_session_expected_position_sides(session),
                )
            )
        ]
        if not positions:
            return None, snapshot.refreshed_at
        if len(positions) == 1:
            return positions[0].avg_price, snapshot.refreshed_at
        total_size = sum((abs(position.position) for position in positions), Decimal("0"))
        if total_size <= 0:
            return positions[0].avg_price, snapshot.refreshed_at
        weighted_value = sum((abs(position.position) * (position.avg_price or Decimal("0")) for position in positions), Decimal("0"))
        return weighted_value / total_size, snapshot.refreshed_at

    @staticmethod
    def _strategy_live_chart_canvas_note(
        *,
        pending_entry_count: int,
        position_refreshed_at: datetime | None,
        live_pnl_refreshed_at: datetime | None,
        stop_price: Decimal | None,
    ) -> str:
        parts: list[str] = []
        if pending_entry_count > 0:
            parts.append(f"\u6302\u5355 {pending_entry_count} \u6761")
        if stop_price is not None:
            parts.append("\u6b62\u635f\u5df2\u540c\u6b65")
        if position_refreshed_at is not None:
            parts.append(f"\u6301\u4ed3\u7f13\u5b58 {position_refreshed_at.strftime('%H:%M:%S')}")
        if live_pnl_refreshed_at is not None and live_pnl_refreshed_at != position_refreshed_at:
            parts.append(f"\u6d6e\u76c8\u7f13\u5b58 {live_pnl_refreshed_at.strftime('%H:%M:%S')}")
        return " | ".join(parts)

    def _strategy_live_chart_status_text(
        self,
        session: StrategySession,
        *,
        live_pnl: Decimal | None,
        pending_entry_count: int,
        has_position: bool,
        stop_price: Decimal | None,
    ) -> str:
        parts = [
            f"\u72b6\u6001 {session.display_status}",
            f"\u5b9e\u65f6\u6d6e\u76c8\u4e8f {_format_optional_usdt_precise(live_pnl, places=2)} USDT",
            f"\u51c0\u76c8\u4e8f {_format_optional_usdt_precise(session.net_pnl_total, places=2)} USDT",
        ]
        if has_position:
            parts.append("\u5f53\u524d\u6709\u6301\u4ed3")
        elif pending_entry_count > 0:
            parts.append(f"\u5f53\u524d\u6709\u6302\u5355 x{pending_entry_count}")
        else:
            parts.append("\u5f53\u524d\u65e0\u6301\u4ed3/\u6302\u5355")
        if stop_price is not None:
            parts.append(f"\u6b62\u635f {format_decimal(stop_price)}")
        if session.config.uses_daily_filter():
            parts.append(session.config.daily_filter_summary())
        if self._session_runtime_heartbeat_expected(session) or session.last_runtime_heartbeat_at is not None:
            parts.append(self._session_runtime_heartbeat_note(session))
        last_message = (session.last_message or "").strip()
        if last_message:
            if len(last_message) > 72:
                last_message = f"{last_message[:72]}..."
            parts.append(f"\u6700\u8fd1\u6d88\u606f {last_message}")
        return " | ".join(parts)

    @staticmethod
    def _strategy_live_chart_footer_text(
        *,
        session: StrategySession,
        trade_inst_id: str,
        chart_refreshed_at: datetime,
        position_refreshed_at: datetime | None,
        live_pnl_refreshed_at: datetime | None,
        candle_count: int,
        latest_candle_confirmed: bool,
    ) -> str:
        candle_state = "\u5df2\u6536\u76d8" if latest_candle_confirmed else "\u672a\u6536\u76d8"
        parts = [
            f"\u5408\u7ea6 {trade_inst_id}",
            f"\u5468\u671f {session.config.bar}",
            f"\u6700\u8fd1\u5237\u65b0 {chart_refreshed_at.strftime('%H:%M:%S')}",
            f"K\u7ebf {candle_count} \u6839",
            f"\u5f53\u524dK\u7ebf {candle_state}",
            f"\u81ea\u52a8\u5237\u65b0 {DEFAULT_STRATEGY_LIVE_CHART_REFRESH_MS // 1000} \u79d2",
        ]
        if position_refreshed_at is not None:
            parts.append(f"\u6301\u4ed3\u7f13\u5b58 {position_refreshed_at.strftime('%H:%M:%S')}")
        if live_pnl_refreshed_at is not None and live_pnl_refreshed_at != position_refreshed_at:
            parts.append(f"\u6d6e\u76c8\u7f13\u5b58 {live_pnl_refreshed_at.strftime('%H:%M:%S')}")
        if session.config.uses_daily_filter():
            parts.append(session.config.daily_filter_summary())
        return " | ".join(parts)

    def _finish_strategy_template_import(
        self,
        *,
        source: str,
        record: StrategyTemplateRecord,
        definition: StrategyDefinition,
        applied_api: str,
        api_note: str,
    ) -> None:
        self._enqueue_log(
            f"已导入策略参数：{source} | 策略={definition.name} | API={applied_api or '-'} | {api_note}"
        )
        duplicate_session = self._find_duplicate_strategy_session(api_name=applied_api, config=record.config) if applied_api else None
        if duplicate_session is not None:
            self._focus_session_row(duplicate_session.session_id)
            messagebox.showwarning(
                "导入完成",
                self._format_duplicate_launch_block_message(duplicate_session, imported=True),
            )
            return

        summary = "\n".join(
            [
                f"已导入：{definition.name}",
                f"交易标的：{self.symbol.get()}",
                f"API：{applied_api or '-'}",
                api_note,
                "导入文件不包含 API 密钥，只会复用本机当前或同名 API 配置。",
                "如需复制参数开新策略，请先改标的或切换 API，再启动。",
                "",
                "是否现在就按这套参数启动？",
            ]
        )
        if messagebox.askyesno("导入完成", summary):
            self.start()

    def _template_record_from_launcher(self, *, force_run_mode: str | None = None) -> StrategyTemplateRecord:
        definition = self._selected_strategy_definition()
        original_run_mode_label = self.run_mode_label.get()
        if force_run_mode is not None:
            self.run_mode_label.set(_reverse_lookup_label(RUN_MODE_OPTIONS, force_run_mode, original_run_mode_label))
        try:
            _, config = self._collect_inputs(definition)
        finally:
            if force_run_mode is not None:
                self.run_mode_label.set(original_run_mode_label)
        if force_run_mode == "signal_only" and not supports_signal_only(definition.strategy_id):
            raise ValueError(f"{definition.name} 当前不支持只发信号邮件模式。")
        return StrategyTemplateRecord(
            strategy_id=definition.strategy_id,
            strategy_name=definition.name,
            api_name=self._current_credential_profile(),
            direction_label=_strategy_template_direction_label(
                definition.strategy_id,
                config,
                fallback=self.signal_mode_label.get() or definition.default_signal_label,
            ),
            run_mode_label=_reverse_lookup_label(RUN_MODE_OPTIONS, config.run_mode, self.run_mode_label.get()),
            symbol=_launcher_symbol_from_strategy_config(definition.strategy_id, config),
            config=config,
        )

    def _clone_template_record_for_symbol(self, record: StrategyTemplateRecord, symbol: str) -> StrategyTemplateRecord:
        normalized_symbol = _normalize_symbol_input(symbol)
        if not normalized_symbol:
            raise ValueError("复制草稿时缺少有效标的。")
        cloned_config = replace(
            record.config,
            inst_id=normalized_symbol,
            trade_inst_id=normalized_symbol if record.config.trade_inst_id is not None else None,
            local_tp_sl_inst_id=None,
        )
        return StrategyTemplateRecord(
            strategy_id=record.strategy_id,
            strategy_name=record.strategy_name,
            api_name=record.api_name,
            direction_label=record.direction_label,
            run_mode_label=record.run_mode_label,
            symbol=normalized_symbol,
            config=cloned_config,
            exported_at=record.exported_at,
        )

    def _clone_template_record_for_targets(
        self,
        record: StrategyTemplateRecord,
        trade_symbol: str,
        trigger_symbol: str = "",
    ) -> StrategyTemplateRecord:
        normalized_trade = _normalize_symbol_input(trade_symbol)
        if not normalized_trade:
            raise ValueError("复制草稿时缺少有效的交易标的。")
        normalized_trigger = _normalize_symbol_input(trigger_symbol) or normalized_trade
        trigger_matches_trade = normalized_trigger == normalized_trade
        cloned_config = replace(
            record.config,
            inst_id=normalized_trigger,
            trade_inst_id=normalized_trade if (not trigger_matches_trade or record.config.trade_inst_id is not None) else None,
            local_tp_sl_inst_id=None if trigger_matches_trade else normalized_trigger,
            tp_sl_mode="exchange" if trigger_matches_trade else "local_custom",
        )
        return StrategyTemplateRecord(
            strategy_id=record.strategy_id,
            strategy_name=record.strategy_name,
            api_name=record.api_name,
            direction_label=record.direction_label,
            run_mode_label=record.run_mode_label,
            symbol=self._format_strategy_symbol_display(normalized_trigger, normalized_trade),
            config=cloned_config,
            exported_at=record.exported_at,
        )

    def _load_trader_desk_snapshot(self) -> None:
        try:
            snapshot = load_trader_desk_snapshot()
        except Exception as exc:
            self._enqueue_log(f"读取交易员管理台数据失败：{exc}")
            return
        self._trader_desk_drafts = list(snapshot.drafts)
        self._trader_desk_runs = list(snapshot.runs)
        self._trader_desk_slots = list(snapshot.slots)
        self._trader_desk_events = list(snapshot.events)
        for slot in self._trader_desk_slots:
            self._update_session_counter_from_session_id(slot.session_id)
        self._repair_trader_desk_slots_from_trade_ledger()

    def _save_trader_desk_snapshot(self) -> None:
        try:
            save_trader_desk_snapshot(self._trader_desk_snapshot_for_ui())
        except Exception as exc:
            self._enqueue_log(f"保存交易员管理台数据失败：{exc}")

    def _trader_desk_snapshot_for_ui(self) -> TraderDeskSnapshot:
        return TraderDeskSnapshot(
            drafts=list(self._trader_desk_drafts),
            runs=list(self._trader_desk_runs),
            slots=list(self._trader_desk_slots),
            events=list(self._trader_desk_events),
        )

    def _repair_trader_desk_slots_from_trade_ledger(self) -> None:
        ledger_by_history_id = {
            record.history_record_id: record
            for record in self._strategy_trade_ledger_records
            if record.history_record_id
        }
        changed = False
        for slot in self._trader_desk_slots:
            if slot.status not in {"closed_profit", "closed_loss", "closed_manual"}:
                continue
            history_record_id = str(slot.history_record_id or "").strip()
            if not history_record_id:
                continue
            ledger_record = ledger_by_history_id.get(history_record_id)
            if ledger_record is None:
                continue
            updated_fields = {
                "opened_at": ledger_record.opened_at,
                "closed_at": ledger_record.closed_at,
                "released_at": ledger_record.closed_at,
                "entry_price": ledger_record.entry_price,
                "exit_price": ledger_record.exit_price,
                "size": ledger_record.size,
                "net_pnl": ledger_record.net_pnl or Decimal("0"),
                "close_reason": ledger_record.close_reason or slot.close_reason,
            }
            for field_name, field_value in updated_fields.items():
                if getattr(slot, field_name) != field_value:
                    setattr(slot, field_name, field_value)
                    changed = True
        if changed:
            self._save_trader_desk_snapshot()

    @staticmethod
    def _session_runtime_snapshot_for_ui(session: StrategySession) -> dict[str, object]:
        return {
            "session_id": session.session_id,
            "runtime_status": session.display_status or session.status,
            "last_message": session.last_message,
            "last_message_at": session.last_message_at,
            "started_at": session.started_at,
            "ended_reason": session.ended_reason,
            "is_running": bool(session.engine.is_running or session.stop_cleanup_in_progress),
            "log_file_path": str(session.log_file_path) if session.log_file_path is not None else "",
            "last_runtime_heartbeat_at": session.last_runtime_heartbeat_at,
            "last_runtime_heartbeat_label": session.last_runtime_heartbeat_label,
        }

    def _trader_runtime_snapshot_for_ui(self, trader_id: str) -> dict[str, object] | None:
        normalized = trader_id.strip()
        if not normalized:
            return None
        run = self._trader_desk_run_by_id(normalized)
        preferred_session_id = run.armed_session_id if run is not None else ""
        sessions = [session for session in self.sessions.values() if session.trader_id == normalized]
        if preferred_session_id:
            for session in sessions:
                if session.session_id == preferred_session_id:
                    return self._session_runtime_snapshot_for_ui(session)
        if sessions:
            sessions.sort(
                key=lambda item: (
                    1 if (item.engine.is_running or item.stop_cleanup_in_progress) else 0,
                    item.started_at,
                    item.session_id,
                ),
                reverse=True,
            )
            return self._session_runtime_snapshot_for_ui(sessions[0])
        if preferred_session_id:
            return {
                "session_id": preferred_session_id,
                "runtime_status": "未找到活动会话",
                "last_message": "",
                "started_at": None,
                "ended_reason": "当前交易员记录里保留了 watcher 会话号，但主界面里已经找不到这条会话。",
                "is_running": False,
                "log_file_path": "",
            }
        return None

    def _trader_desk_draft_by_id(self, trader_id: str) -> TraderDraftRecord | None:
        normalized = trader_id.strip()
        if not normalized:
            return None
        for draft in self._trader_desk_drafts:
            if draft.trader_id == normalized:
                return draft
        return None

    def _trader_desk_run_by_id(self, trader_id: str, *, create: bool = False) -> TraderRunState | None:
        normalized = trader_id.strip()
        if not normalized:
            return None
        for run in self._trader_desk_runs:
            if run.trader_id == normalized:
                return run
        if not create:
            return None
        run = TraderRunState(trader_id=normalized, updated_at=datetime.now())
        self._trader_desk_runs.append(run)
        return run

    def _trader_desk_slot_for_session(
        self,
        session_id: str,
        trader_slot_id: str = "",
    ) -> TraderSlotRecord | None:
        normalized_slot_id = trader_slot_id.strip()
        if normalized_slot_id:
            for slot in self._trader_desk_slots:
                if slot.slot_id == normalized_slot_id:
                    return slot
        normalized = session_id.strip()
        if not normalized:
            return None
        active_statuses = {"watching", "open"}
        active_matches = [
            slot
            for slot in self._trader_desk_slots
            if slot.session_id == normalized and slot.status in active_statuses
        ]
        if active_matches:
            return max(active_matches, key=lambda item: (item.created_at, item.slot_id))
        all_matches = [slot for slot in self._trader_desk_slots if slot.session_id == normalized]
        if not all_matches:
            return None
        return max(all_matches, key=lambda item: (item.created_at, item.slot_id))

    def _trader_desk_slots_for_statuses(self, trader_id: str, statuses: set[str]) -> list[TraderSlotRecord]:
        return [slot for slot in trader_slots_for(self._trader_desk_slots, trader_id) if slot.status in statuses]

    def _trader_desk_next_slot_id(self, trader_id: str) -> str:
        base = f"{trader_id}-{datetime.now():%Y%m%d%H%M%S%f}"
        slot_id = base
        suffix = 2
        known_ids = {slot.slot_id for slot in self._trader_desk_slots}
        while slot_id in known_ids:
            slot_id = f"{base}-{suffix}"
            suffix += 1
        return slot_id

    def _trader_desk_next_event_id(self, trader_id: str) -> str:
        base = f"{trader_id}-{datetime.now():%Y%m%d%H%M%S%f}"
        event_id = base
        suffix = 2
        known_ids = {event.event_id for event in self._trader_desk_events}
        while event_id in known_ids:
            event_id = f"{base}-{suffix}"
            suffix += 1
        return event_id

    def _update_session_counter_from_session_id(self, session_id: str) -> None:
        normalized = str(session_id or "").strip().upper()
        match = re.fullmatch(r"S(\d+)", normalized)
        if match is None:
            return
        self._session_counter = max(self._session_counter, int(match.group(1)))

    def _trader_desk_add_event(self, trader_id: str, message: str, *, level: str = "info") -> None:
        text = str(message or "").strip()
        normalized = trader_id.strip()
        if not normalized or not text:
            return
        self._trader_desk_events.append(
            TraderEventRecord(
                event_id=self._trader_desk_next_event_id(normalized),
                trader_id=normalized,
                created_at=datetime.now(),
                level=level,
                message=text,
            )
        )
        self._trader_desk_events.sort(key=lambda item: (item.created_at, item.event_id), reverse=True)
        self._trader_desk_events = self._trader_desk_events[:400]
        QuantApp._log_trader_desk_message(self, normalized, text)

    def _trader_desk_log_api_name(self, trader_id: str) -> str:
        normalized = str(trader_id or "").strip()
        if not normalized:
            return ""
        draft = self._trader_desk_draft_by_id(normalized)
        if draft is not None:
            payload = draft.template_payload if isinstance(draft.template_payload, dict) else {}
            api_name = str(payload.get("api_name") or "").strip()
            if api_name:
                return api_name
        for slot in getattr(self, "_trader_desk_slots", []):
            if slot.trader_id == normalized:
                api_name = str(getattr(slot, "api_name", "") or "").strip()
                if api_name:
                    return api_name
        sessions = getattr(self, "sessions", {})
        for session in sessions.values() if isinstance(sessions, dict) else []:
            if str(getattr(session, "trader_id", "") or "").strip() == normalized:
                api_name = str(getattr(session, "api_name", "") or "").strip()
                if api_name:
                    return api_name
        profile_getter = getattr(self, "_current_credential_profile", None)
        if callable(profile_getter):
            return str(profile_getter() or "").strip()
        return ""

    def _log_trader_desk_message(self, trader_id: str, message: str) -> None:
        normalized = str(trader_id or "").strip()
        text = str(message or "").strip()
        if not normalized or not text:
            return
        api_name = QuantApp._trader_desk_log_api_name(self, normalized)
        if api_name:
            self._enqueue_log(f"[{api_name}] [交易员管理台] [{normalized}] {text}")
        else:
            self._enqueue_log(f"[交易员管理台] [{normalized}] {text}")

    @staticmethod
    def _expected_trader_stop_reason(reason: str) -> bool:
        normalized = str(reason or "").strip()
        if not normalized:
            return False
        markers = (
            "人工暂停",
            "手动平仓",
            "用户手动停止",
            "信号观察台手动停止",
            "应用关闭",
            "待恢复",
            "恢复启动失败",
            "停止清理失败",
        )
        return any(marker in normalized for marker in markers)

    @staticmethod
    def _session_stop_reason_text(session: StrategySession) -> str:
        ended_reason = str(getattr(session, "ended_reason", "") or "").strip()
        if ended_reason:
            return ended_reason
        last_message = str(getattr(session, "last_message", "") or "").strip()
        if last_message.startswith("策略停止，原因："):
            detail = last_message.partition("：")[2].strip()
            return detail or last_message
        return "策略线程结束"

    def _save_trader_desk_draft(self, draft: TraderDraftRecord) -> None:
        for index, current in enumerate(self._trader_desk_drafts):
            if current.trader_id == draft.trader_id:
                self._trader_desk_drafts[index] = draft
                break
        else:
            self._trader_desk_drafts.append(draft)
        self._save_trader_desk_snapshot()

    def _delete_trader_desk_draft(self, trader_id: str) -> None:
        draft = self._trader_desk_draft_by_id(trader_id)
        if draft is None:
            raise ValueError("未找到对应的交易员草稿。")
        api_name = QuantApp._trader_desk_log_api_name(self, trader_id)
        self._cleanup_stale_trader_watchers(trader_id)
        active_sessions = [
            session
            for session in self.sessions.values()
            if session.trader_id == trader_id and (session.engine.is_running or session.stop_cleanup_in_progress)
        ]
        if active_sessions:
            raise ValueError("该交易员仍有关联会话在运行，请先暂停或平仓。")
        active_slots = self._trader_desk_slots_for_statuses(trader_id, {"watching", "open"})
        if active_slots:
            raise ValueError("该交易员仍有活动中的额度格，请先暂停或平仓。")
        self._trader_desk_drafts = [item for item in self._trader_desk_drafts if item.trader_id != trader_id]
        self._trader_desk_runs = [item for item in self._trader_desk_runs if item.trader_id != trader_id]
        self._trader_desk_slots = [item for item in self._trader_desk_slots if item.trader_id != trader_id]
        self._trader_desk_events = [item for item in self._trader_desk_events if item.trader_id != trader_id]
        self._save_trader_desk_snapshot()
        if api_name:
            self._enqueue_log(f"[{api_name}] [交易员管理台] [{trader_id}] 已删除。")
        else:
            QuantApp._log_trader_desk_message(self, trader_id, "已删除。")

    def _trader_desk_symbol_choices(self) -> list[str]:
        return list(dict.fromkeys(self._custom_trigger_symbol_values + self._default_symbol_values))

    def _trader_desk_market_price(self, inst_id: str, price_type: str) -> Decimal | None:
        normalized_inst_id = inst_id.strip().upper()
        if not normalized_inst_id:
            return None
        cached = self._trader_gate_price_cache.get(normalized_inst_id)
        now = datetime.now()
        ticker: OkxTicker
        if cached is not None and (now - cached[0]).total_seconds() < 3:
            ticker = cached[1]
        else:
            ticker = self.client.get_ticker(normalized_inst_id)
            self._trader_gate_price_cache[normalized_inst_id] = (now, ticker)
        normalized_type = str(price_type or "mark").strip().lower()
        candidate = (
            ticker.last
            if normalized_type == "last"
            else ticker.index
            if normalized_type == "index"
            else ticker.mark
        )
        return candidate or ticker.last or ticker.mark or ticker.index

    def _trader_desk_gate_passes(self, draft: TraderDraftRecord) -> bool:
        if not draft.gate.enabled:
            return True
        current_price = self._trader_desk_market_price(draft.gate.trigger_inst_id, draft.gate.trigger_price_type)
        if current_price is None:
            return False
        return trader_gate_allows_price(draft.gate, current_price)

    @staticmethod
    def _trader_wave_lock_signal_from_session(session: StrategySession) -> str:
        strategy_id = str(getattr(session, "strategy_id", "") or "").strip()
        signal_mode = str(getattr(getattr(session, "config", None), "signal_mode", "") or "").strip().lower()
        if strategy_id:
            try:
                preferred_direction = strategy_preferred_direction(strategy_id, signal_mode)
            except KeyError:
                preferred_direction = None
            if preferred_direction is not None:
                return preferred_direction
        if signal_mode == "long_only":
            return "long"
        if signal_mode == "short_only":
            return "short"
        direction_label = str(getattr(session, "direction_label", "") or "").strip()
        if "只做多" in direction_label:
            return "long"
        if "只做空" in direction_label:
            return "short"
        return ""

    def _is_trader_wave_lock_active(self, draft: TraderDraftRecord, run: TraderRunState) -> bool:
        locked_signal = str(run.wave_lock_signal or "").strip().lower()
        if locked_signal not in {"long", "short"}:
            return False
        record = _strategy_template_record_from_payload(draft.template_payload)
        if record is None:
            return False
        config = replace(record.config, run_mode="trade")
        strategy_id = str(config.strategy_id or "").strip()
        if not strategy_id:
            return False
        try:
            family = get_strategy_runtime_profile(strategy_id).family
        except KeyError:
            return False
        if family == "dynamic_order":
            strategy = EmaDynamicOrderStrategy()
            lookback = recommended_indicator_lookback(
                config.ema_period,
                config.trend_ema_period,
                config.atr_period,
                config.resolved_entry_reference_ema_period(),
                DEFAULT_DEBUG_ATR_PERIOD,
            )
        elif family in {"cross_breakout_long", "cross_breakdown_short"}:
            strategy = EmaAtrStrategy()
            lookback = recommended_indicator_lookback(
                config.ema_period,
                config.trend_ema_period,
                config.big_ema_period,
                config.atr_period,
                DEFAULT_DEBUG_ATR_PERIOD,
            )
        elif family == "ema5_ema8":
            strategy = EmaCrossEmaStopStrategy()
            lookback = recommended_indicator_lookback(
                config.ema_period,
                config.trend_ema_period,
                config.big_ema_period,
                config.atr_period,
                DEFAULT_DEBUG_ATR_PERIOD,
            )
        else:
            return False

        try:
            candles = self.client.get_candles(config.inst_id, config.bar, limit=lookback)
        except Exception as exc:
            QuantApp._log_trader_desk_message(
                self,
                draft.trader_id,
                f"波段锁检查失败：{_format_network_error_message(str(exc))}",
            )
            return True
        confirmed = [candle for candle in candles if candle.confirmed]
        if len(confirmed) < 2:
            return True
        hint_inst = self._find_instrument_for_fixed_order_size_hint(config.inst_id, fetch_if_missing=False)
        price_inc = hint_inst.tick_size if hint_inst is not None else None
        decision = strategy.evaluate(confirmed, config, price_increment=price_inc)
        current_signal = str(decision.signal or "").strip().lower()
        if current_signal == locked_signal:
            return True
        run.wave_lock_signal = ""
        run.updated_at = datetime.now()
        self._trader_desk_add_event(
            draft.trader_id,
            f"波段锁已解除 | 原锁方向={locked_signal.upper()} | 当前信号={current_signal.upper() or 'NONE'}",
        )
        self._save_trader_desk_snapshot()
        return False

    def _trader_desk_start_slot(self, trader_id: str) -> bool:
        draft = self._trader_desk_draft_by_id(trader_id)
        run = self._trader_desk_run_by_id(trader_id, create=True)
        if draft is None or run is None:
            raise ValueError("未找到对应的交易员草稿。")
        if run.status not in {"running", "quota_exhausted"}:
            return False
        if run.armed_session_id:
            return False
        if trader_has_watching_slot(self._trader_desk_slots, trader_id):
            return False
        remaining = trader_remaining_quota_steps(draft, self._trader_desk_slots)
        if remaining <= 0:
            if run.status != "quota_exhausted":
                run.status = "quota_exhausted"
                run.paused_reason = "额度已满，等待释放。"
                run.updated_at = datetime.now()
                self._trader_desk_add_event(trader_id, "额度已满，暂停补位等待释放。", level="warning")
                self._save_trader_desk_snapshot()
            return False
        if not self._trader_desk_gate_passes(draft):
            if run.paused_reason != "价格开关未满足。":
                run.paused_reason = "价格开关未满足。"
                run.updated_at = datetime.now()
                self._save_trader_desk_snapshot()
            return False

        record = _strategy_template_record_from_payload(draft.template_payload)
        if record is None:
            run.status = "stopped"
            run.paused_reason = "草稿缺少有效模板。"
            run.updated_at = datetime.now()
            self._trader_desk_add_event(trader_id, "启动 watcher 失败：草稿缺少有效模板。", level="error")
            self._save_trader_desk_snapshot()
            return False
        definition = self._resolve_strategy_template_definition(record)
        resolved_api_name, _ = _resolve_import_api_profile(
            record.api_name,
            self._current_credential_profile(),
            set(self._credential_profiles.keys()),
        )
        target_api_name = resolved_api_name or self._current_credential_profile()
        credentials = self._credentials_for_profile_or_none(target_api_name)
        if credentials is None:
            run.status = "stopped"
            run.paused_reason = f"未找到 API：{target_api_name}"
            run.updated_at = datetime.now()
            self._trader_desk_add_event(trader_id, f"启动 watcher 失败：未找到 API {target_api_name}。", level="error")
            self._save_trader_desk_snapshot()
            return False

        slot_id = self._trader_desk_next_slot_id(trader_id)
        config = replace(
            record.config,
            run_mode="trade",
            risk_amount=None,
            order_size=draft.unit_quota,
            trader_virtual_stop_loss=True,
        )
        notifier = self._build_notifier(config, target_api_name)
        run.armed_session_id = "__starting__"
        try:
            session_id = self._start_strategy_session(
                definition=definition,
                credentials=credentials,
                config=config,
                notifier=notifier,
                api_name=target_api_name,
                direction_label=_strategy_template_direction_label(
                    definition.strategy_id,
                    config,
                    fallback=record.direction_label or definition.default_signal_label,
                ),
                run_mode_label=_reverse_lookup_label(RUN_MODE_OPTIONS, config.run_mode, record.run_mode_label),
                source_label=f"交易员 {trader_id}",
                select_session=False,
                allow_duplicate_launch=True,
                trader_id=trader_id,
                trader_slot_id=slot_id,
            )
        except Exception as exc:
            run.armed_session_id = ""
            run.status = "stopped"
            run.paused_reason = str(exc)
            run.updated_at = datetime.now()
            self._trader_desk_add_event(trader_id, f"启动 watcher 失败：{exc}", level="error")
            self._save_trader_desk_snapshot()
            return False

        now = datetime.now()
        self._trader_desk_slots.append(
            TraderSlotRecord(
                slot_id=slot_id,
                trader_id=trader_id,
                session_id=session_id,
                api_name=target_api_name,
                strategy_name=definition.name,
                symbol=self._format_strategy_symbol_display(config.inst_id, config.trade_inst_id),
                bar=str(config.bar or "").strip(),
                direction_label=record.direction_label or definition.default_signal_label,
                status="watching",
                quota_occupied=False,
                created_at=now,
            )
        )
        run.status = "running"
        run.paused_reason = ""
        run.armed_session_id = session_id
        run.last_started_at = now
        run.last_event_at = now
        run.updated_at = now
        draft.updated_at = now
        self._trader_desk_add_event(
            trader_id,
            "已启动 watcher"
            f" | 会话={session_id}"
            f" | 周期={config.bar}"
            f" | 固定数量={format_decimal(draft.unit_quota)}"
            f" | 剩余额度格={trader_remaining_quota_steps(draft, self._trader_desk_slots)}",
        )
        self._save_trader_desk_snapshot()
        return True

    def _ensure_trader_watcher(self, trader_id: str) -> None:
        draft = self._trader_desk_draft_by_id(trader_id)
        run = self._trader_desk_run_by_id(trader_id)
        if draft is None or run is None:
            return
        if run.status not in {"running", "quota_exhausted"}:
            return
        self._cleanup_stale_trader_watchers(trader_id)
        if trader_has_watching_slot(self._trader_desk_slots, trader_id):
            return
        if self._is_trader_wave_lock_active(draft, run):
            lock_signal = str(run.wave_lock_signal or "").strip().lower()
            QuantApp._log_trader_desk_message(
                self,
                trader_id,
                f"波段锁生效，跳过补位 | 锁方向={lock_signal.upper() or '-'} | 等待当前波失效后再开新单",
            )
            return
        remaining = trader_remaining_quota_steps(draft, self._trader_desk_slots)
        if remaining <= 0:
            if run.status != "quota_exhausted":
                run.status = "quota_exhausted"
                run.paused_reason = "额度已满，等待释放。"
                run.updated_at = datetime.now()
                self._trader_desk_add_event(trader_id, "额度已满，暂停补位等待释放。", level="warning")
                self._save_trader_desk_snapshot()
            return
        if run.status == "quota_exhausted":
            run.status = "running"
            run.paused_reason = ""
            run.updated_at = datetime.now()
        self._trader_desk_start_slot(trader_id)

    def _cleanup_stale_trader_watchers(self, trader_id: str) -> None:
        run = self._trader_desk_run_by_id(trader_id, create=True)
        if run is None:
            return
        changed = False
        now = datetime.now()
        for slot in self._trader_desk_slots_for_statuses(trader_id, {"watching"}):
            session = self.sessions.get(slot.session_id)
            if session is not None and (session.engine.is_running or session.stop_cleanup_in_progress or session.status in {"运行中", "停止中", "恢复中"}):
                continue
            slot.status = "stopped"
            slot.closed_at = slot.closed_at or now
            slot.released_at = slot.released_at or now
            slot.close_reason = slot.close_reason or "watcher 会话不存在或已停止"
            if run.armed_session_id == slot.session_id:
                run.armed_session_id = ""
                run.last_event_at = now
                run.updated_at = now
            self._trader_desk_add_event(
                trader_id,
                f"检测到失效 watcher，已清理 | 会话={slot.session_id} | 原因={slot.close_reason}",
                level="warning",
            )
            changed = True
        if changed:
            self._save_trader_desk_snapshot()

    def start_trader_draft(self, trader_id: str) -> None:
        draft = self._trader_desk_draft_by_id(trader_id)
        run = self._trader_desk_run_by_id(trader_id, create=True)
        if draft is None or run is None:
            raise ValueError("未找到对应的交易员草稿。")
        now = datetime.now()
        draft.status = "ready"
        draft.updated_at = now
        run.status = "running"
        run.paused_reason = ""
        run.updated_at = now
        run.last_started_at = now
        run.wave_lock_signal = ""
        self._trader_desk_add_event(trader_id, "已启动交易员。")
        self._save_trader_desk_snapshot()
        self._ensure_trader_watcher(trader_id)

    def pause_trader_draft(self, trader_id: str) -> None:
        draft = self._trader_desk_draft_by_id(trader_id)
        run = self._trader_desk_run_by_id(trader_id, create=True)
        if draft is None or run is None:
            raise ValueError("未找到对应的交易员草稿。")
        now = datetime.now()
        draft.status = "paused"
        draft.updated_at = now
        run.status = "paused_manual"
        run.paused_reason = "人工暂停。"
        run.updated_at = now
        session_ids = [slot.session_id for slot in self._trader_desk_slots_for_statuses(trader_id, {"watching"})]
        for session_id in session_ids:
            self._request_stop_strategy_session(
                session_id,
                ended_reason="交易员人工暂停",
                source_label=f"交易员 {trader_id} 人工暂停",
                show_dialog=False,
            )
        self._trader_desk_add_event(trader_id, f"已人工暂停交易员，停止 watcher {len(session_ids)} 个。", level="warning")
        self._save_trader_desk_snapshot()

    def resume_trader_draft(self, trader_id: str) -> None:
        draft = self._trader_desk_draft_by_id(trader_id)
        run = self._trader_desk_run_by_id(trader_id, create=True)
        if draft is None or run is None:
            raise ValueError("未找到对应的交易员草稿。")
        now = datetime.now()
        draft.status = "ready"
        draft.updated_at = now
        run.status = "running"
        run.paused_reason = ""
        run.updated_at = now
        self._trader_desk_add_event(trader_id, "已恢复交易员。")
        self._save_trader_desk_snapshot()
        self._ensure_trader_watcher(trader_id)

    def flatten_trader_draft(self, trader_id: str, flatten_mode: str = "market") -> None:
        draft = self._trader_desk_draft_by_id(trader_id)
        run = self._trader_desk_run_by_id(trader_id, create=True)
        if draft is None or run is None:
            raise ValueError("未找到对应的交易员草稿。")
        normalized_flatten_mode = self._normalize_trader_manual_flatten_mode(flatten_mode)
        now = datetime.now()
        draft.status = "paused"
        draft.updated_at = now
        run.status = "paused_manual"
        run.paused_reason = "人工平仓。"
        run.armed_session_id = ""
        run.updated_at = now
        active_slots = self._trader_desk_slots_for_statuses(trader_id, {"watching", "open"})
        session_ids = sorted({slot.session_id for slot in active_slots if slot.session_id})
        for session_id in session_ids:
            self._request_stop_strategy_session(
                session_id,
                ended_reason="交易员手动平仓",
                source_label=f"交易员 {trader_id} 手动平仓",
                show_dialog=False,
            )
        watching_slots = [slot for slot in active_slots if slot.status == "watching"]
        for slot in watching_slots:
            slot.status = "stopped"
            slot.quota_occupied = False
            slot.closed_at = slot.closed_at or now
            slot.released_at = slot.released_at or now
            slot.close_reason = slot.close_reason or "人工平仓停止 watcher"
        open_slots = [slot for slot in active_slots if slot.status == "open"]
        submitted_count, stale_count, failed_count = self._submit_trader_manual_flatten_orders(
            draft,
            open_slots,
            now,
            flatten_mode=normalized_flatten_mode,
        )
        if submitted_count or stale_count or failed_count:
            self._trader_desk_add_event(
                trader_id,
                "手动平仓结果 | "
                f"方式={self._trader_manual_flatten_mode_label(normalized_flatten_mode)} | "
                f"已提交平仓单 {submitted_count} 个 | "
                f"已清理无真实持仓槽位 {stale_count} 个 | "
                f"提交失败 {failed_count} 个",
                level="warning",
            )
        self._trader_desk_add_event(
            trader_id,
            f"已请求手动平仓/停止 {len(session_ids)} 个额度格 | 方式={self._trader_manual_flatten_mode_label(normalized_flatten_mode)}。",
            level="warning",
        )
        self._save_trader_desk_snapshot()

    @staticmethod
    def _trader_manual_flatten_open_side(
        config: StrategyConfig,
    ) -> tuple[str, str, str | None]:
        long_pos_side = "long" if config.position_mode == "long_short" else None
        short_pos_side = "short" if config.position_mode == "long_short" else None
        signal_mode = str(config.signal_mode or "").strip().lower()
        if signal_mode == "long_only":
            return ("sell", "long", long_pos_side)
        if signal_mode == "short_only":
            return ("buy", "short", short_pos_side)
        raise ValueError("交易员手动平仓仅支持只做多或只做空策略。")

    @staticmethod
    def _trader_position_closeable_size(position: OkxPosition) -> Decimal:
        base = position.avail_position
        if base is None or base == 0:
            base = position.position
        return abs(base)

    @staticmethod
    def _trader_slot_flatten_size(slot: TraderSlotRecord, draft: TraderDraftRecord) -> Decimal:
        if slot.size is not None and slot.size > 0:
            return slot.size
        return draft.unit_quota

    @staticmethod
    def _build_trader_manual_flatten_cl_ord_id(slot: TraderSlotRecord) -> str:
        session_token = "".join(ch for ch in slot.session_id.lower() if ch.isascii() and ch.isalnum())[:4] or "sess"
        strategy_token = "".join(ch for ch in slot.strategy_name.lower() if ch.isascii() and ch.isalnum())[:4] or "trdr"
        suffix = datetime.now().strftime("%m%d%H%M%S%f")[-15:]
        return with_custom_order_id_prefix(f"{session_token}{strategy_token}exi{suffix}")

    @staticmethod
    def _normalize_trader_manual_flatten_mode(flatten_mode: str) -> str:
        normalized = str(flatten_mode or "").strip().lower()
        if normalized == "best_quote":
            return "best_quote"
        return "market"

    @staticmethod
    def _trader_manual_flatten_mode_label(flatten_mode: str) -> str:
        if QuantApp._normalize_trader_manual_flatten_mode(flatten_mode) == "best_quote":
            return "挂买一/卖一平仓"
        return "市价平仓"

    def _lookup_trader_manual_flatten_order_status(
        self,
        credentials: Credentials,
        config: StrategyConfig,
        *,
        inst_id: str,
        result: OkxOrderResult,
    ):
        order_id = (result.ord_id or "").strip()
        client_order_id = (result.cl_ord_id or "").strip()
        if not order_id and not client_order_id:
            return None
        for _ in range(3):
            try:
                status = self.client.get_order(
                    credentials,
                    config,
                    inst_id=inst_id,
                    ord_id=order_id or None,
                    cl_ord_id=client_order_id or None,
                )
            except Exception:
                threading.Event().wait(0.2)
                continue
            return status
        return None

    def _lookup_trader_manual_flatten_exit_price(
        self,
        credentials: Credentials,
        config: StrategyConfig,
        *,
        inst_id: str,
        result: OkxOrderResult,
    ) -> Decimal | None:
        status = self._lookup_trader_manual_flatten_order_status(
            credentials,
            config,
            inst_id=inst_id,
            result=result,
        )
        if status is None:
            return None
        return status.avg_price or status.price

    def _resolve_trader_best_quote_flatten_price(
        self,
        instrument: Instrument,
        *,
        side: str,
    ) -> Decimal:
        order_book = None
        try:
            order_book = self.client.get_order_book(instrument.inst_id, depth=5)
        except Exception:
            order_book = None
        ticker = self.client.get_ticker(instrument.inst_id)
        if side == "buy":
            raw_price = order_book.bids[0][0] if order_book is not None and order_book.bids else ticker.bid
            if raw_price is None or raw_price <= 0:
                raise ValueError(f"{instrument.inst_id} 当前缺少买一价，无法按买一挂平空单。")
            return snap_to_increment(raw_price, instrument.tick_size, "down")
        raw_price = order_book.asks[0][0] if order_book is not None and order_book.asks else ticker.ask
        if raw_price is None or raw_price <= 0:
            raise ValueError(f"{instrument.inst_id} 当前缺少卖一价，无法按卖一挂平多单。")
        return snap_to_increment(raw_price, instrument.tick_size, "up")

    @staticmethod
    def _clear_trader_manual_flatten_pending(slot: TraderSlotRecord) -> None:
        slot.pending_manual_exit_mode = ""
        slot.pending_manual_exit_inst_id = ""
        slot.pending_manual_exit_order_id = ""
        slot.pending_manual_exit_cl_ord_id = ""

    def _mark_trader_slot_manual_flatten_closed(
        self,
        slot: TraderSlotRecord,
        *,
        now: datetime,
        exit_price: Decimal | None,
        flatten_mode: str,
    ) -> None:
        normalized_flatten_mode = self._normalize_trader_manual_flatten_mode(flatten_mode)
        slot.status = "closed_manual"
        slot.quota_occupied = False
        slot.closed_at = slot.closed_at or now
        slot.released_at = slot.released_at or now
        if normalized_flatten_mode == "best_quote":
            slot.close_reason = "人工最优价挂单平仓已成交"
        else:
            slot.close_reason = "人工手动平仓"
        slot.exit_price = exit_price
        self._clear_trader_manual_flatten_pending(slot)

    def _submit_trader_manual_flatten_orders(
        self,
        draft: TraderDraftRecord,
        open_slots: list[TraderSlotRecord],
        now: datetime,
        *,
        flatten_mode: str = "market",
    ) -> tuple[int, int, int]:
        normalized_flatten_mode = self._normalize_trader_manual_flatten_mode(flatten_mode)
        if not open_slots:
            return (0, 0, 0)
        config = _deserialize_strategy_config_snapshot(draft.template_payload.get("config_snapshot"))
        if config is None:
            raise ValueError("交易员草稿缺少可用的策略配置快照，无法执行手动平仓。")
        credentials = self._credentials_for_profile_or_none(str(draft.template_payload.get("api_name") or ""))
        if credentials is None:
            raise ValueError("当前找不到该交易员对应的 API 凭证，无法执行手动平仓。")
        trade_inst_id = (
            config.trade_inst_id
            or config.inst_id
            or str(draft.template_payload.get("symbol") or "")
        ).strip().upper()
        if not trade_inst_id:
            raise ValueError("交易员草稿缺少交易标的，无法执行手动平仓。")
        close_side, expected_position_side, pos_side = self._trader_manual_flatten_open_side(config)
        instrument = self.client.get_instrument(trade_inst_id)
        positions = self.client.get_positions(credentials, environment=config.environment)
        remaining_live_size = sum(
            self._trader_position_closeable_size(position)
            for position in positions
            if position.inst_id.strip().upper() == trade_inst_id
            and _format_pos_side(position.pos_side, position.position).strip().lower() == expected_position_side
            and ((position.mgn_mode or "").strip().lower() or config.trade_mode) == config.trade_mode
        )

        submitted_count = 0
        stale_count = 0
        failed_count = 0
        for slot in sorted(open_slots, key=lambda item: (item.created_at, item.slot_id)):
            if slot.pending_manual_exit_order_id or slot.pending_manual_exit_cl_ord_id:
                self._trader_desk_add_event(
                    draft.trader_id,
                    f"跳过重复手动平仓提交 | 会话={slot.session_id} | 方式={self._trader_manual_flatten_mode_label(slot.pending_manual_exit_mode)} | 已有待成交平仓单",
                    level="warning",
                )
                continue
            requested_size = self._trader_slot_flatten_size(slot, draft)
            if remaining_live_size <= 0:
                slot.status = "stopped"
                slot.quota_occupied = False
                slot.closed_at = slot.closed_at or now
                slot.released_at = slot.released_at or now
                slot.close_reason = "人工平仓时未检测到交易所持仓"
                self._clear_trader_manual_flatten_pending(slot)
                stale_count += 1
                continue

            close_size = snap_to_increment(min(requested_size, remaining_live_size), instrument.lot_size, "down")
            if close_size < instrument.min_size:
                slot.status = "stopped"
                slot.quota_occupied = False
                slot.closed_at = slot.closed_at or now
                slot.released_at = slot.released_at or now
                slot.close_reason = "人工平仓时剩余交易所持仓不足最小下单量"
                self._clear_trader_manual_flatten_pending(slot)
                stale_count += 1
                continue

            try:
                if normalized_flatten_mode == "best_quote":
                    best_quote_price = self._resolve_trader_best_quote_flatten_price(instrument, side=close_side)
                    result = self.client.place_simple_order(
                        credentials,
                        config,
                        inst_id=trade_inst_id,
                        side=close_side,
                        size=close_size,
                        ord_type="limit",
                        pos_side=pos_side,
                        price=best_quote_price,
                        cl_ord_id=self._build_trader_manual_flatten_cl_ord_id(slot),
                    )
                else:
                    best_quote_price = None
                    result = self.client.place_simple_order(
                        credentials,
                        config,
                        inst_id=trade_inst_id,
                        side=close_side,
                        size=close_size,
                        ord_type="market",
                        pos_side=pos_side,
                        cl_ord_id=self._build_trader_manual_flatten_cl_ord_id(slot),
                    )
            except Exception as exc:
                failed_count += 1
                slot.note = _format_network_error_message(str(exc))
                self._trader_desk_add_event(
                    draft.trader_id,
                    f"手动平仓提交失败 | 会话={slot.session_id} | 合约={trade_inst_id} | 方式={self._trader_manual_flatten_mode_label(normalized_flatten_mode)} | 原因={slot.note}",
                    level="warning",
                )
                continue

            order_status = self._lookup_trader_manual_flatten_order_status(
                credentials,
                config,
                inst_id=trade_inst_id,
                result=result,
            )
            latest_exit_price = None if order_status is None else (order_status.avg_price or order_status.price)
            latest_state = "" if order_status is None else str(order_status.state or "").strip().lower()

            slot.pending_manual_exit_mode = normalized_flatten_mode
            slot.pending_manual_exit_inst_id = trade_inst_id
            slot.pending_manual_exit_order_id = (result.ord_id or "").strip()
            slot.pending_manual_exit_cl_ord_id = (result.cl_ord_id or "").strip()

            if latest_state == "filled":
                self._mark_trader_slot_manual_flatten_closed(
                    slot,
                    now=now,
                    exit_price=latest_exit_price,
                    flatten_mode=normalized_flatten_mode,
                )
                slot.note = (
                    f"人工平仓已成交 | 方式={self._trader_manual_flatten_mode_label(normalized_flatten_mode)} | "
                    f"ordId={(result.ord_id or '-').strip() or '-'}"
                )
                remaining_live_size = max(remaining_live_size - close_size, Decimal("0"))
            else:
                slot.note = (
                    f"人工平仓单已提交 | 方式={self._trader_manual_flatten_mode_label(normalized_flatten_mode)} | "
                    f"ordId={(result.ord_id or '-').strip() or '-'} | "
                    f"clOrdId={(result.cl_ord_id or '-').strip() or '-'}"
                )
                if normalized_flatten_mode == "best_quote" and best_quote_price is not None:
                    slot.note = f"{slot.note} | 挂单价={format_decimal(best_quote_price)}"
                slot.close_reason = f"人工{self._trader_manual_flatten_mode_label(normalized_flatten_mode)}待成交"
                self._trader_desk_add_event(
                    draft.trader_id,
                    f"人工平仓单已提交待成交 | 会话={slot.session_id} | 合约={trade_inst_id} | 方式={self._trader_manual_flatten_mode_label(normalized_flatten_mode)} | 状态={latest_state or 'unknown'}",
                    level="warning",
                )
            submitted_count += 1

        return (submitted_count, stale_count, failed_count)

    def force_clear_trader_draft(self, trader_id: str) -> None:
        draft = self._trader_desk_draft_by_id(trader_id)
        run = self._trader_desk_run_by_id(trader_id, create=True)
        if draft is None or run is None:
            raise ValueError("未找到对应的交易员草稿。")
        now = datetime.now()
        draft.status = "paused"
        draft.updated_at = now
        run.status = "paused_manual"
        run.paused_reason = "人工强制清格。"
        run.armed_session_id = ""
        run.last_event_at = now
        run.updated_at = now

        stop_requested = 0
        for session in [item for item in self.sessions.values() if item.trader_id == trader_id]:
            if session.stop_cleanup_in_progress or not session.engine.is_running:
                continue
            if self._request_stop_strategy_session(
                session.session_id,
                ended_reason="交易员强制清格",
                source_label=f"交易员 {trader_id} 强制清格",
                show_dialog=False,
            ):
                stop_requested += 1

        cleared_slots = 0
        for slot in trader_slots_for(self._trader_desk_slots, trader_id):
            if slot.status in {"closed_profit", "closed_loss", "closed_manual"}:
                continue
            previous_status = slot.status
            slot.status = "stopped"
            slot.quota_occupied = False
            slot.closed_at = slot.closed_at or now
            slot.released_at = slot.released_at or now
            if previous_status == "open":
                slot.close_reason = "人工强制清格（未同步平仓结果）"
            else:
                slot.close_reason = slot.close_reason or "人工强制清格"
            cleared_slots += 1

        self._trader_desk_add_event(
            trader_id,
            f"已强制清理 {cleared_slots} 个额度格 | 已请求停止 {stop_requested} 个关联会话 | "
            "本地额度占用已释放，请人工确认交易所真实仓位/委托。",
            level="warning",
        )
        self._save_trader_desk_snapshot()

    def _signal_observer_session_rows(self) -> list[dict[str, str]]:
        rows: list[dict[str, str]] = []
        ordered = sorted(self.sessions.values(), key=lambda item: (item.started_at, item.session_id), reverse=True)
        for session in ordered:
            if session.config.run_mode != "signal_only":
                continue
            rows.append(
                {
                    "session_id": session.session_id,
                    "api_name": session.api_name or "-",
                    "strategy_name": session.strategy_name,
                    "symbol": session.symbol,
                    "status": session.display_status,
                    "last_message": session.last_message or "-",
                }
            )
        return rows

    def _stop_sessions_by_id(self, session_ids: list[str]) -> None:
        for session_id in session_ids:
            session = self.sessions.get(session_id)
            if session is None:
                continue
            if session.config.run_mode != "signal_only":
                self._enqueue_log(f"{session.log_prefix} 仅支持由信号观察台停止 signal_only 会话。")
                continue
            if session.stop_cleanup_in_progress:
                continue
            if not session.engine.is_running:
                continue
            session.stop_cleanup_in_progress = True
            session.status = "停止中"
            session.runtime_status = "停止中"
            session.ended_reason = "信号观察台手动停止"
            session.engine.stop()
            session.engine.wait_stopped(timeout=1.5)
            session.stop_cleanup_in_progress = False
            session.status = "已停止"
            session.runtime_status = "已停止"
            session.stopped_at = datetime.now()
            self._upsert_session_row(session)
            self._refresh_selected_session_details()
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, "信号观察台已停止该会话。")

    def _delete_signal_observer_sessions_by_id(self, session_ids: list[str]) -> tuple[int, list[str]]:
        tree = getattr(self, "session_tree", None)
        tree_exists = tree is not None and tree.winfo_exists()
        selected_before = tree.selection()[0] if tree_exists and tree.selection() else None
        deleted_ids: list[str] = []
        blocked_ids: list[str] = []
        for session_id in session_ids:
            session = self.sessions.get(session_id)
            if session is None:
                continue
            if session.config.run_mode != "signal_only" or not QuantApp._session_can_be_cleared(session):
                blocked_ids.append(session_id)
                continue
            self.sessions.pop(session_id, None)
            self._remove_recoverable_strategy_session(session_id)
            if tree_exists and tree.exists(session_id):
                tree.delete(session_id)
            deleted_ids.append(session_id)
        if deleted_ids:
            if tree_exists:
                remaining = tuple(tree.get_children())
                next_selection = QuantApp._next_session_selection_after_clear(selected_before, remaining)
                if next_selection is not None:
                    tree.selection_set(next_selection)
                    tree.focus(next_selection)
                    tree.see(next_selection)
            self._refresh_selected_session_details()
            self._refresh_running_session_summary()
        return len(deleted_ids), blocked_ids

    def _launch_strategy_template_record(
        self,
        record: StrategyTemplateRecord,
        *,
        source_label: str,
        ask_confirm: bool,
    ) -> str:
        definition = self._resolve_strategy_template_definition(record)
        resolved_api_name, _ = _resolve_import_api_profile(
            record.api_name,
            self._current_credential_profile(),
            set(self._credential_profiles.keys()),
        )
        target_api_name = resolved_api_name or self._current_credential_profile()
        credentials = self._credentials_for_profile_or_none(target_api_name)
        if credentials is None:
            raise ValueError(f"未找到 API 配置：{target_api_name}")
        config = self._config_with_api_environment(record.config, target_api_name)
        if config.run_mode == "signal_only" and not supports_signal_only(definition.strategy_id):
            raise ValueError(f"{definition.name} 当前不支持只发信号邮件模式。")
        if ask_confirm and not self._confirm_start(definition, config):
            raise ValueError("已取消启动。")
        notifier = self._build_notifier(config, target_api_name)
        self._save_credentials_now(silent=True)
        self._save_notification_settings_now(silent=True)
        return self._start_strategy_session(
            definition=definition,
            credentials=credentials,
            config=config,
            notifier=notifier,
            api_name=target_api_name,
            direction_label=_strategy_template_direction_label(
                definition.strategy_id,
                config,
                fallback=record.direction_label or definition.default_signal_label,
            ),
            run_mode_label=_reverse_lookup_label(RUN_MODE_OPTIONS, config.run_mode, record.run_mode_label),
            source_label=source_label,
            select_session=ask_confirm,
        )

    def _start_strategy_session(
        self,
        *,
        definition: StrategyDefinition,
        credentials: Credentials,
        config: StrategyConfig,
        notifier: EmailNotifier | None,
        api_name: str,
        direction_label: str,
        run_mode_label: str,
        source_label: str = "",
        select_session: bool = True,
        allow_duplicate_launch: bool = False,
        trader_id: str = "",
        trader_slot_id: str = "",
        semi_auto_pool_id: str = "",
        semi_auto_task_id: str = "",
        semi_auto_mode: str = "",
    ) -> str:
        self._validate_strategy_session_environment(api_name=api_name, config=config)
        if not allow_duplicate_launch:
            duplicate_session = self._find_duplicate_strategy_session(api_name=api_name, config=config)
            if duplicate_session is not None:
                if select_session:
                    self._focus_session_row(duplicate_session.session_id)
                raise ValueError(self._format_duplicate_launch_block_message(duplicate_session, imported=False))
        session_id = self._next_session_id()
        session_strategy_name = self._strategy_session_display_name(definition, config)
        session_symbol = self._format_strategy_symbol_display(config.inst_id, config.trade_inst_id)
        session_started_at = datetime.now()
        session_log_path = strategy_session_log_file_path(
            started_at=session_started_at,
            session_id=session_id,
            strategy_name=session_strategy_name,
            symbol=session_symbol,
            api_name=api_name,
        ).resolve()
        session_notifier = self._build_session_notifier(config, session_id, api_name)
        engine = self._create_session_engine(
            strategy_id=definition.strategy_id,
            strategy_name=session_strategy_name,
            session_id=session_id,
            symbol=session_symbol,
            api_name=api_name,
            log_file_path=session_log_path,
            notifier=session_notifier,
            direction_label=direction_label,
            run_mode_label=run_mode_label,
            trader_id=trader_id.strip(),
        )
        session = StrategySession(
            session_id=session_id,
            api_name=api_name,
            strategy_id=definition.strategy_id,
            strategy_name=session_strategy_name,
            symbol=session_symbol,
            direction_label=direction_label,
            run_mode_label=run_mode_label,
            engine=engine,
            config=config,
            started_at=session_started_at,
            log_file_path=session_log_path,
            recovery_root_dir=session_log_path.parent,
            recovery_supported=self._strategy_session_supports_recovery(config),
            trader_id=trader_id.strip(),
            trader_slot_id=trader_slot_id.strip(),
            semi_auto_pool_id=semi_auto_pool_id.strip(),
            semi_auto_task_id=semi_auto_task_id.strip(),
            semi_auto_mode=semi_auto_mode.strip(),
            strategy_group_id=build_strategy_group_id(
                api_name=api_name,
                strategy_id=definition.strategy_id,
                strategy_name=session_strategy_name,
                symbol=session_symbol,
                direction_label=direction_label,
                run_mode_label=run_mode_label,
                config_snapshot=_serialize_strategy_config_snapshot(config),
                trader_id=trader_id.strip(),
            ),
        )

        self.sessions[session_id] = session
        set_notifier_logger = getattr(session_notifier, "set_logger", None)
        if callable(set_notifier_logger):
            set_notifier_logger(self._session_email_logger(session))
        self._upsert_session_row(session)
        try:
            engine.start(credentials, config)
        except Exception:
            self.sessions.pop(session_id, None)
            if self.session_tree.exists(session_id):
                self.session_tree.delete(session_id)
            raise
        self._record_strategy_session_started(session)
        if select_session:
            self.session_tree.selection_set(session_id)
            self.session_tree.focus(session_id)
        self._refresh_selected_session_details()
        if source_label:
            self._log_session_message(session, f"{source_label} 已提交启动请求。")
        else:
            self._log_session_message(session, "已提交启动请求。")
        return session_id

    @staticmethod
    def _strategy_session_display_name(definition: StrategyDefinition, config: StrategyConfig) -> str:
        if getattr(definition, "strategy_id", "") != STRATEGY_XZZB_WEEKLY_B_ID:
            return definition.name
        from okx_quant.strategies.xzzb_weekly import backtest_confirmation_bar

        confirmation_bar = backtest_confirmation_bar(config.bar, config.mtf_filter_bar)
        label = "日线" if confirmation_bar == "1D" else "周线"
        return f"XZZB B {label}过滤"

    @staticmethod
    def _resolve_xzzb_launcher_timeframes(
        symbol: str,
        bar: str,
        confirmation_bar: str | None,
        *,
        normalize_primary: bool = False,
    ) -> tuple[str, str]:
        """Resolve XZZB's live timeframe pair without inheriting generic MTF defaults."""
        from okx_quant.strategies.xzzb_weekly import BEST_PRESETS, backtest_confirmation_bar

        supported_bars = {"1H", "4H", "1D"}
        normalized_bar = str(bar or "").strip()
        if normalized_bar not in supported_bars:
            if not normalize_primary:
                raise ValueError("XZZB B 实盘周期仅支持 1H、4H、1D")
            base_ccy = str(symbol or "").strip().upper().split("-")[0]
            preset = BEST_PRESETS.get(base_ccy)
            normalized_bar = preset[0] if preset and preset[0] in supported_bars else "1D"

        default_confirmation = "1W" if normalized_bar == "1D" else "1D"
        normalized_confirmation = str(confirmation_bar or "").strip()
        if not normalized_confirmation:
            normalized_confirmation = default_confirmation
        try:
            backtest_confirmation_bar(normalized_bar, normalized_confirmation)
        except ValueError:
            normalized_confirmation = default_confirmation
        return normalized_bar, normalized_confirmation

    def start(self) -> None:
        try:
            definition = self._selected_strategy_definition()
            credentials, config = self._collect_inputs(definition)
            notifier = self._build_notifier(config, credentials.profile_name or self._current_credential_profile())
            if not self._confirm_start(definition, config):
                return

            self._save_credentials_now(silent=True)
            self._save_notification_settings_now(silent=True)
            api_name = credentials.profile_name or self._current_credential_profile()
            self._start_strategy_session(
                definition=definition,
                credentials=credentials,
                config=config,
                notifier=notifier,
                api_name=api_name,
                direction_label=self.signal_mode_label.get(),
                run_mode_label=self.run_mode_label.get(),
                select_session=True,
            )
        except Exception as exc:
            messagebox.showerror("启动失败", str(exc))

    def stop_selected_session(self) -> None:
        session = self._selected_session()
        if session is None:
            messagebox.showinfo("提示", "请先在右侧选择一个策略会话。")
            return
        self._request_stop_strategy_session(
            session.session_id,
            ended_reason="用户手动停止",
            source_label="用户手动停止",
            show_dialog=True,
        )

    def pause_selected_session(self) -> None:
        session = self._selected_session()
        if session is None:
            messagebox.showinfo("提示", "请先在右侧选择一个策略会话。")
            return
        self._request_stop_strategy_session(
            session.session_id,
            ended_reason="用户暂停",
            source_label="用户暂停",
            show_dialog=True,
            preserve_recovery=True,
        )

    def _run_market_condition_scheduler(self) -> None:
        """Check opt-in independent market gates without touching other APIs."""
        self._market_condition_scheduler_job = None
        for session in tuple(self.sessions.values()):
            if not session.config.uses_runtime_gate():
                continue
            if session.session_id in self._market_condition_scheduler_inflight:
                continue
            if session.status in {"停止中", "暂停中", "恢复中"} or session.stop_cleanup_in_progress:
                continue
            credentials = self._credentials_for_profile_or_none(session.api_name)
            if credentials is None:
                continue
            self._market_condition_scheduler_inflight.add(session.session_id)
            threading.Thread(
                target=self._market_condition_gate_worker,
                args=(session.session_id, credentials),
                daemon=True,
            ).start()
        try:
            self._market_condition_scheduler_job = self.root.after(
                60_000,
                self._run_market_condition_scheduler,
            )
        except Exception:
            self._market_condition_scheduler_job = None

    def _market_condition_gate_worker(self, session_id: str, credentials: Credentials) -> None:
        session = self.sessions.get(session_id)
        if session is None:
            self._market_condition_scheduler_inflight.discard(session_id)
            return
        try:
            allowed, note = session.engine.evaluate_live_market_gate(credentials, session.config)
        except Exception as exc:
            note = f"检查失败：{_format_network_error_message(str(exc))}"
            try:
                self.root.after(
                    0,
                    lambda sid=session_id, detail=note: self._apply_market_condition_gate_error(sid, detail),
                )
            except Exception:
                self._market_condition_scheduler_inflight.discard(session_id)
            return
        try:
            self.root.after(
                0,
                lambda sid=session_id, value=allowed, detail=note: self._apply_market_condition_gate(
                    sid,
                    value,
                    detail,
                ),
            )
        except Exception:
            self._market_condition_scheduler_inflight.discard(session_id)

    def _apply_market_condition_gate_error(self, session_id: str, note: str) -> None:
        self._market_condition_scheduler_inflight.discard(session_id)
        session = self.sessions.get(session_id)
        if session is None:
            return
        session.market_condition_last_checked_at = datetime.now()
        session.market_condition_last_note = note
        self._log_session_message(session, f"行情条件调度暂未更新状态：{note}")

    def _apply_market_condition_gate(self, session_id: str, allowed: bool, note: str) -> None:
        self._market_condition_scheduler_inflight.discard(session_id)
        session = self.sessions.get(session_id)
        if session is None or not session.config.uses_runtime_gate():
            return
        previous = session.market_condition_last_allowed
        session.market_condition_last_allowed = bool(allowed)
        session.market_condition_last_checked_at = datetime.now()
        session.market_condition_last_note = note

        if allowed:
            if (
                session.market_condition_paused
                and session.status in {"已暂停", "待恢复"}
                and not session.engine.is_running
            ):
                self._log_session_message(session, f"行情条件恢复放行，准备恢复策略：{note}")
                self._recover_session(session.session_id, auto=False)
            elif previous is False:
                self._log_session_message(session, f"行情条件恢复放行，策略保持运行：{note}")
            return

        if previous is not False:
            self._log_session_message(session, f"行情条件不满足：{note}")
        if session.status != "运行中" or session.stop_cleanup_in_progress:
            return
        if session.active_trade is not None:
            session.runtime_status = "行情不满足，持仓继续管理"
            self._upsert_session_row(session)
            self._refresh_selected_session_details()
            return
        session.market_condition_paused = True
        self._request_stop_strategy_session(
            session.session_id,
            ended_reason="行情条件不满足，自动暂停",
            source_label="行情条件调度",
            show_dialog=False,
            preserve_recovery=True,
        )

    def _clear_session_manual_management_state(self, session: StrategySession) -> None:
        trade = session.active_trade
        if trade is not None:
            trade.management_mode = "auto"
            trade.manual_reason = ""
            trade.manual_override_stop_price = None
            trade.manual_override_at = None
        try:
            session.engine.resume_automatic_trade_management()
        except Exception:
            pass

    def _set_session_manual_management_state(
        self,
        session: StrategySession,
        *,
        reason: str,
        stop_price: Decimal | None,
        runtime_status: str,
    ) -> None:
        trade = session.active_trade
        if trade is not None:
            trade.management_mode = "manual"
            trade.manual_reason = reason
            trade.manual_override_stop_price = stop_price
            trade.manual_override_at = datetime.now()
            if stop_price is not None:
                trade.current_stop_price = stop_price
        session.runtime_status = runtime_status
        self._upsert_session_row(session)
        self._refresh_selected_session_details()

    def _selected_session_live_position(self, session: StrategySession) -> OkxPosition | None:
        credentials = self._credentials_for_profile_or_none(session.api_name)
        if credentials is None:
            raise ValueError("未找到该会话对应的 API 凭证。")
        positions = self.client.get_positions(credentials, environment=session.config.environment)
        trade_inst_id = _session_trade_inst_id(session)
        expected_sides = _session_expected_position_sides(session)
        matches = [
            position
            for position in positions
            if position.position != 0
            and _position_matches_session_live_pnl(
                position,
                trade_inst_id=trade_inst_id,
                expected_sides=expected_sides,
            )
        ]
        if not matches:
            return None
        if len(matches) == 1:
            return matches[0]
        trade = session.active_trade
        trade_size = abs(trade.size) if trade is not None and trade.size is not None else None
        if trade_size is not None:
            for position in matches:
                avail = abs(position.avail_position or position.position or Decimal("0"))
                total = abs(position.position or Decimal("0"))
                if trade_size in {avail, total}:
                    return position
        return sorted(matches, key=lambda item: abs(item.position), reverse=True)[0]

    def manual_flatten_selected_session(self) -> None:
        session = self._selected_session()
        if session is None:
            messagebox.showinfo("提示", "请先在右侧选择一个策略会话。", parent=self.root)
            return
        if session.active_trade is None:
            messagebox.showinfo("提示", "当前选中策略没有处于管理中的持仓。", parent=self.root)
            return
        confirmed = messagebox.askyesno(
            "确认提前平仓",
            f"确认对会话 {session.session_id} 当前持仓执行市价提前平仓吗？\n\n策略不会停止，当前轮结束后会继续等待下一轮信号。",
            parent=self.root,
        )
        if not confirmed:
            return
        try:
            position = self._selected_session_live_position(session)
            if position is None:
                raise ValueError("当前没有检测到可平的真实持仓。")
            previous_profile = self._positions_context_profile_name
            self._positions_context_profile_name = session.api_name
            try:
                result, _price, normalized_mode = self._submit_selected_position_manual_flatten(position, "market")
            finally:
                self._positions_context_profile_name = previous_profile
            # The manual close order has no strategy client-order-id.  Keep its
            # exchange order id on the active round before switching the engine
            # to manual management, otherwise later settlement only sees
            # strategy-tagged orders and cannot attribute this close.
            trade = session.active_trade
            if trade is not None:
                trade.exit_order_id = str(result.ord_id or "").strip()
                trade.close_reason_hint = "人工提前平仓"
            session.engine.mark_manual_flatten()
            self._set_session_manual_management_state(
                session,
                reason="manual_flatten",
                stop_price=None,
                runtime_status="人工平仓中",
            )
            mode_label = self._position_manual_flatten_mode_label(normalized_mode)
            self._log_session_message(
                session,
                f"人工提前平仓已提交 | 方式={mode_label} | ordId={result.ord_id or '-'} | "
                "等待 OKX 成交确认后结算并写入策略总账本。",
            )
        except Exception as exc:
            messagebox.showerror("提前平仓失败", str(exc), parent=self.root)

    def manual_adjust_selected_session_stop_loss(self) -> None:
        session = self._selected_session()
        if session is None:
            messagebox.showinfo("提示", "请先在右侧选择一个策略会话。", parent=self.root)
            return
        trade = session.active_trade
        if trade is None:
            messagebox.showinfo("提示", "当前选中策略没有处于管理中的持仓。", parent=self.root)
            return
        try:
            position = self._selected_session_live_position(session)
            if position is None:
                raise ValueError("当前没有检测到真实持仓，不能修改止损。")
            current_stop = trade.current_stop_price or trade.initial_stop_price
            if current_stop is None or current_stop <= 0:
                raise ValueError("当前轮缺少有效止损价，暂时不能修改。")
            current_price = self.client.get_trigger_price(_session_trade_inst_id(session), session.config.tp_sl_trigger_type)
            raw = simpledialog.askstring(
                "修改止损",
                f"请输入新的止损价。\n当前止损：{format_decimal(current_stop)}\n当前价格：{format_decimal(current_price)}",
                initialvalue=format_decimal(current_stop),
                parent=self.root,
            )
            if raw is None:
                return
            try:
                new_stop = Decimal(str(raw).strip())
            except InvalidOperation as exc:
                raise ValueError("止损价格格式无效。") from exc
            if new_stop <= 0:
                raise ValueError("止损价格必须大于 0。")
            direction = derive_position_direction(position)
            if direction == "long":
                if new_stop >= current_price:
                    raise ValueError("多头止损必须低于当前价格。")
                if new_stop < current_stop:
                    raise ValueError("当前版本只允许把多头止损收紧，不能放宽。")
            else:
                if new_stop <= current_price:
                    raise ValueError("空头止损必须高于当前价格。")
                if new_stop > current_stop:
                    raise ValueError("当前版本只允许把空头止损收紧，不能放宽。")

            if session.config.tp_sl_mode == "exchange" and not session.config.trader_virtual_stop_loss:
                credentials = self._credentials_for_profile_or_none(session.api_name)
                if credentials is None:
                    raise ValueError("未找到该会话对应的 API 凭证。")
                instrument = self.client.get_instrument(_session_trade_inst_id(session))
                algo_id = (trade.protective_algo_id or "").strip() or None
                algo_cl_ord_id = (trade.protective_algo_cl_ord_id or "").strip() or None
                if not algo_id and not algo_cl_ord_id:
                    protective_order = self._find_recoverable_protective_order(
                        credentials,
                        session,
                        inst_type=instrument.inst_type,
                        inst_id=instrument.inst_id,
                        direction=direction,
                    )
                    if protective_order is None:
                        raise ValueError(
                            "未找到当前持仓对应的 OKX 止损算法单（algoId/algoClOrdId），"
                            "可能已触发或撤销，请先刷新持仓后重试。"
                        )
                    algo_id = (protective_order.algo_id or "").strip() or None
                    algo_cl_ord_id = (
                        (protective_order.algo_client_order_id or protective_order.client_order_id or "").strip()
                        or None
                    )
                    if not algo_id and not algo_cl_ord_id:
                        raise ValueError(
                            "已找到保护单，但 OKX 未返回可用于改单的算法单编号，请先刷新持仓后重试。"
                        )
                    trade.protective_algo_id = algo_id or trade.protective_algo_id
                    trade.protective_algo_cl_ord_id = algo_cl_ord_id or trade.protective_algo_cl_ord_id
                    self._log_session_message(
                        session,
                        "修改止损前已从 OKX 恢复保护单编号"
                        f" | algoId={algo_id or '-'} | algoClOrdId={algo_cl_ord_id or '-'}",
                    )
                session.engine.amend_exchange_manual_stop_loss(
                    credentials,
                    session.config,
                    trade_instrument=instrument,
                    algo_id=algo_id,
                    algo_cl_ord_id=algo_cl_ord_id,
                    stop_loss=new_stop,
                )
            else:
                session.engine.set_manual_stop_loss_override(new_stop)

            self._set_session_manual_management_state(
                session,
                reason="manual_stop_loss",
                stop_price=new_stop,
                runtime_status="持仓人工接管中",
            )
            self._log_session_message(
                session,
                f"人工止损已改为 {format_decimal(new_stop)}，当前轮暂停自动止损管理。",
            )
        except Exception as exc:
            messagebox.showerror("修改止损失败", str(exc), parent=self.root)

    def resume_selected_session_auto_management(self) -> None:
        session = self._selected_session()
        if session is None:
            messagebox.showinfo("提示", "请先在右侧选择一个策略会话。", parent=self.root)
            return
        trade = session.active_trade
        if trade is None:
            messagebox.showinfo("提示", "当前选中策略没有处于管理中的持仓。", parent=self.root)
            return
        if str(trade.management_mode or "auto").strip().lower() != "manual":
            messagebox.showinfo("提示", "当前轮已经处于自动管理状态。", parent=self.root)
            return
        self._clear_session_manual_management_state(session)
        session.runtime_status = "持仓监控中"
        self._upsert_session_row(session)
        self._refresh_selected_session_details()
        self._log_session_message(session, "当前轮已恢复自动止盈管理，动态止盈/止损继续接管。")

    def _request_stop_strategy_session(
        self,
        session_id: str,
        *,
        ended_reason: str,
        source_label: str,
        show_dialog: bool,
        preserve_recovery: bool = False,
    ) -> bool:
        session = self.sessions.get(session_id)
        if session is None:
            return False
        if session.stop_cleanup_in_progress:
            if show_dialog:
                messagebox.showinfo("提示", "这个策略正在执行停止清理，请稍等。")
            return False
        if not session.engine.is_running:
            if show_dialog:
                messagebox.showinfo("提示", "这个策略已经停止了。")
            return False
        if session.config.run_mode == "signal_only":
            self._stop_sessions_by_id([session.session_id])
            return True

        credentials = self._credentials_for_profile_or_none(session.api_name)
        session.engine.stop()
        QuantApp._mark_strategy_session_stopped_pending_audit(
            self,
            session,
            ended_reason=ended_reason,
            show_dialog=show_dialog,
        )
        self._log_session_message(session, f"{source_label}，策略线程已停止，后台继续检查本策略委托与持仓。")
        if credentials is None:
            session.stop_cleanup_in_progress = False
            session.ended_reason = f"{ended_reason}（未找到对应API凭证，未执行撤单检查）"
            self._upsert_session_row(session)
            self._refresh_selected_session_details()
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, "停止清理失败：未找到该会话对应的 API 凭证，请人工检查委托与仓位。")
            if show_dialog:
                messagebox.showwarning(
                    "停止提醒",
                    "策略线程已收到停止请求，但当前找不到该会话对应的 API 凭证。\n\n请人工检查：\n- 当前委托是否还有残留\n- 是否已经成交并留下仓位",
                )
            return False
        threading.Thread(
            target=self._stop_session_cleanup_worker,
            args=(session.session_id, credentials),
            daemon=True,
        ).start()
        return True

    def _credentials_for_profile_or_none(self, profile_name: str) -> Credentials | None:
        target = profile_name.strip() or self._current_credential_profile()
        prompt = threading.current_thread() is threading.main_thread()
        ensure_access = getattr(self, "_ensure_credential_profile_access", None)
        if callable(ensure_access):
            if not ensure_access(target, prompt=prompt):
                return None
        current_profile = self._current_credential_profile()
        if target == current_profile:
            current_credentials = self._current_credentials_or_none()
            if current_credentials is not None:
                return Credentials(
                    api_key=current_credentials.api_key,
                    secret_key=current_credentials.secret_key,
                    passphrase=current_credentials.passphrase,
                    profile_name=target,
                )
        snapshot = self._credential_profiles.get(target)
        if not snapshot:
            return None
        api_key = str(snapshot.get("api_key", "")).strip()
        secret_key = str(snapshot.get("secret_key", "")).strip()
        passphrase = str(snapshot.get("passphrase", "")).strip()
        if not api_key or not secret_key or not passphrase:
            return None
        return Credentials(
            api_key=api_key,
            secret_key=secret_key,
            passphrase=passphrase,
            profile_name=target,
        )

    def _load_strategy_stop_cleanup_snapshot(
        self,
        session: StrategySession,
        credentials: Credentials,
        environment: str,
    ) -> StrategyStopCleanupSnapshot:
        inst_types = QuantApp._strategy_stop_cleanup_inst_types(session)
        include_pending_algo = QuantApp._strategy_stop_cleanup_needs_algo_scan(session)
        pending_orders = self.client.get_pending_orders(
            credentials,
            environment=environment,
            inst_types=inst_types,
            limit=60,
            include_algo=include_pending_algo,
        )
        order_history = self.client.get_order_history(
            credentials,
            environment=environment,
            inst_types=inst_types,
            limit=80,
            include_algo=False,
        )
        inst_type = inst_types[0] if inst_types else None
        positions = self.client.get_positions(credentials, environment=environment, inst_type=inst_type)
        return StrategyStopCleanupSnapshot(
            effective_environment=environment,
            pending_orders=pending_orders,
            order_history=order_history,
            positions=positions,
        )

    @staticmethod
    def _strategy_stop_cleanup_inst_types(session: StrategySession) -> tuple[str, ...]:
        trade_inst_id = str(
            getattr(getattr(session, "config", None), "trade_inst_id", "")
            or getattr(getattr(session, "config", None), "inst_id", "")
            or getattr(session, "symbol", "")
            or ""
        ).strip().upper()
        inst_type = infer_inst_type(trade_inst_id) if trade_inst_id else ""
        return (inst_type,) if inst_type else ("SWAP",)

    @staticmethod
    def _strategy_stop_cleanup_needs_algo_scan(session: StrategySession) -> bool:
        config = getattr(session, "config", None)
        tp_sl_mode = str(getattr(config, "tp_sl_mode", "") or "").strip().lower()
        if tp_sl_mode != "exchange":
            return False
        if bool(getattr(config, "trader_virtual_stop_loss", False)):
            return False
        return True

    def _load_strategy_stop_cleanup_pending_orders(
        self,
        session: StrategySession,
        credentials: Credentials,
        *,
        environment: str,
    ) -> list[OkxTradeOrderItem]:
        return self.client.get_pending_orders(
            credentials,
            environment=environment,
            inst_types=QuantApp._strategy_stop_cleanup_inst_types(session),
            limit=60,
            include_algo=QuantApp._strategy_stop_cleanup_needs_algo_scan(session),
        )

    def _load_strategy_stop_cleanup_snapshot_with_fallback(
        self,
        session: StrategySession,
        credentials: Credentials,
    ) -> StrategyStopCleanupSnapshot:
        environment = session.config.environment
        try:
            return self._load_strategy_stop_cleanup_snapshot(session, credentials, environment)
        except Exception as exc:
            if UiStrategySessionsMixin._uses_durable_strategy_recovery(session.config):
                raise
            message = str(exc)
            if "50101" not in message or "current environment" not in message:
                raise
            alternate = "live" if environment == "demo" else "demo"
            snapshot = self._load_strategy_stop_cleanup_snapshot(session, credentials, alternate)
            snapshot.environment_note = f"停止检查自动切换到 {'实盘' if alternate == 'live' else '模拟'} 环境执行。"
            return snapshot

    def _perform_stop_session_cleanup(
        self,
        session: StrategySession,
        credentials: Credentials,
    ) -> StrategyStopCleanupResult:
        initial_snapshot = self._load_strategy_stop_cleanup_snapshot_with_fallback(session, credentials)
        effective_environment = initial_snapshot.effective_environment
        initial_pending = [item for item in initial_snapshot.pending_orders if _trade_order_belongs_to_session(item, session)]
        cancelable_pending = [
            item for item in initial_pending if _trade_order_session_role(item, session) in {"ent", "exi"}
        ]

        cancel_requested_summaries: list[str] = []
        cancel_failed_summaries: list[str] = []
        for item in cancelable_pending:
            try:
                result = self._cancel_pending_order_request(credentials, environment=effective_environment, item=item)
                cancel_requested_summaries.append(
                    f"{_trade_order_cancel_summary(item)} | sCode={result.s_code} | sMsg={result.s_msg or 'accepted'}"
                )
            except Exception as exc:
                cancel_failed_summaries.append(
                    f"{_trade_order_cancel_summary(item)} | 原因={_format_network_error_message(str(exc))}"
                )

        pending_loader = getattr(self, "_load_strategy_stop_cleanup_pending_orders", None)
        if not callable(pending_loader):
            pending_loader = lambda session_, credentials_, *, environment: self._load_strategy_stop_cleanup_snapshot(  # noqa: E731
                session_,
                credentials_,
                environment,
            ).pending_orders
        remaining_cancelable = list(cancelable_pending)
        if cancelable_pending:
            for wait_seconds in (0.25, 0.45):
                threading.Event().wait(wait_seconds)
                pending_orders = pending_loader(session, credentials, environment=effective_environment)
                remaining_cancelable = [
                    item for item in pending_orders if _trade_order_session_role(item, session) in {"ent", "exi"}
                ]
                if not remaining_cancelable:
                    break

        wait_stopped = getattr(session.engine, "wait_stopped", None)
        if callable(wait_stopped):
            try:
                wait_stopped(timeout=1.0)
            except Exception:
                pass
        else:
            for _ in range(6):
                if not session.engine.is_running:
                    break
                threading.Event().wait(0.15)

        final_snapshot = self._load_strategy_stop_cleanup_snapshot(session, credentials, effective_environment)

        remaining_cancelable = [
            item
            for item in final_snapshot.pending_orders
            if _trade_order_session_role(item, session) in {"ent", "exi"}
        ]
        protective_pending = [
            item
            for item in final_snapshot.pending_orders
            if _trade_order_session_role(item, session) == "slg"
        ]
        session_history = [item for item in final_snapshot.order_history if _trade_order_belongs_to_session(item, session)]
        filled_orders = [
            item
            for item in session_history
            if (item.filled_size or Decimal("0")) > 0 or (item.state or "").strip().lower() in {"filled", "partially_filled"}
        ]
        trade_inst_id = (session.config.trade_inst_id or session.config.inst_id or "").strip().upper()
        expected_position_sides = _session_expected_position_sides(session)
        open_positions = [
            position
            for position in final_snapshot.positions
            if position.position != 0
            and _position_matches_session_live_pnl(
                position,
                trade_inst_id=trade_inst_id,
                expected_sides=expected_position_sides,
            )
        ]
        ignored_opposite_positions = [
            position
            for position in final_snapshot.positions
            if position.inst_id.strip().upper() == trade_inst_id
            and position.position != 0
            and not _position_matches_session_live_pnl(
                position,
                trade_inst_id=trade_inst_id,
                expected_sides=expected_position_sides,
            )
        ]

        needs_manual_review = bool(cancel_failed_summaries or remaining_cancelable)
        if open_positions and (filled_orders or protective_pending):
            needs_manual_review = True
        if protective_pending and not open_positions:
            needs_manual_review = True

        final_reason_parts: list[str] = []
        if cancel_failed_summaries or remaining_cancelable:
            final_reason_parts.append("撤单未完全确认，需人工检查")
        if open_positions and filled_orders:
            final_reason_parts.append("检测到已成交仓位，需人工判断")
        elif protective_pending:
            final_reason_parts.append("检测到保护委托，需人工确认")
        final_reason = "用户手动停止"
        if final_reason_parts:
            final_reason = f"用户手动停止（{'；'.join(final_reason_parts)}）"

        return StrategyStopCleanupResult(
            session_id=session.session_id,
            effective_environment=effective_environment,
            environment_note=initial_snapshot.environment_note,
            cancel_requested_summaries=tuple(cancel_requested_summaries),
            cancel_failed_summaries=tuple(cancel_failed_summaries),
            remaining_pending_summaries=tuple(_trade_order_cancel_summary(item) for item in remaining_cancelable),
            protective_pending_summaries=tuple(_trade_order_cancel_summary(item) for item in protective_pending),
            filled_order_summaries=tuple(_trade_order_fill_summary(item) for item in filled_orders),
            open_position_summaries=tuple(_position_manual_review_summary(item) for item in open_positions),
            ignored_opposite_position_summaries=tuple(
                _position_manual_review_summary(item) for item in ignored_opposite_positions
            ),
            needs_manual_review=needs_manual_review,
            final_reason=final_reason,
        )

    def _refresh_strategy_session_stop_requested_ui(self, session: StrategySession) -> None:
        self._upsert_session_row(session)
        try:
            selected_session = self._selected_session()
        except Exception:
            selected_session = None
        if selected_session is None or selected_session.session_id != session.session_id:
            return
        root = getattr(self, "root", None)
        if root is not None and hasattr(root, "after"):
            root.after(0, self._refresh_selected_session_details)
            return
        self._refresh_selected_session_details()

    def _mark_strategy_session_stopped_pending_audit(
        self,
        session: StrategySession,
        *,
        ended_reason: str,
        show_dialog: bool,
        preserve_recovery: bool = False,
    ) -> None:
        session.pause_after_cleanup = bool(preserve_recovery)
        session.status = "暂停中" if preserve_recovery else "已停止"
        session.runtime_status = "暂停中" if preserve_recovery else "已停止"
        session.stop_cleanup_in_progress = True
        session.stop_result_show_dialog = show_dialog
        session.ended_reason = ended_reason
        if session.stopped_at is None:
            session.stopped_at = datetime.now()
        if preserve_recovery:
            self._upsert_recoverable_strategy_session(session)
        else:
            self._remove_recoverable_strategy_session(session.session_id)
        QuantApp._refresh_strategy_session_stop_requested_ui(self, session)

    def _stop_session_cleanup_worker(self, session_id: str, credentials: Credentials) -> None:
        session = self.sessions.get(session_id)
        if session is None:
            return
        try:
            result = self._perform_stop_session_cleanup(session, credentials)
        except Exception as exc:
            self.root.after(
                0,
                lambda sid=session_id, msg=str(exc): self._apply_stop_session_cleanup_error(sid, msg),
            )
            return
        self.root.after(0, lambda: self._apply_stop_session_cleanup_result(result))

    def _apply_stop_session_cleanup_result(self, result: StrategyStopCleanupResult) -> None:
        session = self.sessions.get(result.session_id)
        if session is None:
            return
        show_dialog = bool(getattr(session, "stop_result_show_dialog", True))
        should_refresh_active_profile = session.api_name.strip() == self._current_credential_profile()
        preserve_recovery = bool(getattr(session, "pause_after_cleanup", False))
        session.stop_result_show_dialog = True
        session.stop_cleanup_in_progress = False
        session.status = "已暂停" if preserve_recovery else "已停止"
        session.runtime_status = session.status
        if session.stopped_at is None:
            session.stopped_at = datetime.now()
        session.ended_reason = result.final_reason
        if preserve_recovery:
            self._upsert_recoverable_strategy_session(session)
        else:
            self._remove_recoverable_strategy_session(session.session_id)
        self._upsert_session_row(session)
        self._refresh_selected_session_details()
        self._sync_strategy_history_from_session(session)

        if result.environment_note:
            self._log_session_message(session, result.environment_note)
        if result.cancel_requested_summaries:
            self._log_session_message(session, f"停止清理：已提交撤单 {len(result.cancel_requested_summaries)} 条。")
            for summary in result.cancel_requested_summaries:
                self._log_session_message(session, f"停止清理 | 已提交撤单 | {summary}")
        else:
            self._log_session_message(session, "停止清理：未发现需要自动撤销的程序挂单。")
        for summary in result.cancel_failed_summaries:
            self._log_session_message(session, f"停止清理 | 撤单失败 | {summary}")
        for summary in result.remaining_pending_summaries:
            self._log_session_message(session, f"停止清理 | 残留未撤委托 | {summary}")
        for summary in result.filled_order_summaries:
            self._log_session_message(session, f"停止清理 | 检测到已成交委托 | {summary}")
        for summary in result.open_position_summaries:
            self._log_session_message(session, f"停止清理 | 检测到仍有仓位 | {summary}")
        for summary in result.ignored_opposite_position_summaries:
            self._log_session_message(session, f"停止清理 | 检测到反向仓位，非本策略方向，不处理 | {summary}")
        for summary in result.protective_pending_summaries:
            self._log_session_message(session, f"停止清理 | 检测到保护委托 | {summary}")
        self._log_session_message(session, f"停止流程结束 | 结论={result.final_reason}")

        if result.needs_manual_review:
            details: list[str] = [
                f"策略{'已暂停，可恢复' if preserve_recovery else '已停止'}，但检测到需要人工接管的情况。"
            ]
            if result.cancel_failed_summaries or result.remaining_pending_summaries:
                details.append("")
                details.append("委托检查：")
                details.append(
                    f"- 撤单失败 {len(result.cancel_failed_summaries)} 条，残留未确认撤销 {len(result.remaining_pending_summaries)} 条"
                )
            if result.filled_order_summaries and result.open_position_summaries:
                details.append("")
                details.append("已成交且仍有仓位：")
                for summary in result.open_position_summaries[:3]:
                    details.append(f"- {summary}")
            if result.protective_pending_summaries:
                details.append("")
                details.append("保护委托仍在交易所：")
                for summary in result.protective_pending_summaries[:3]:
                    details.append(f"- {summary}")
            details.append("")
            details.append("请人工检查“当前委托 / 账户持仓 / OKX 托管止损”，再决定是否保留、撤单或平仓。")
            if show_dialog:
                messagebox.showwarning("停止提醒", "\n".join(details))
            if should_refresh_active_profile:
                QuantApp._schedule_stop_cleanup_follow_up_refresh(self)
            return

        if show_dialog:
            messagebox.showinfo(
                "暂停结果" if preserve_recovery else "停止结果",
                (
                    f"策略{'已暂停，可恢复' if preserve_recovery else '已停止'}。\n\n"
                    f"自动撤单：{len(result.cancel_requested_summaries)} 条\n"
                    "未发现残留仓位或需人工接管的问题。"
                ),
            )
        if should_refresh_active_profile:
            QuantApp._schedule_stop_cleanup_follow_up_refresh(self)

    def _apply_stop_session_cleanup_error(self, session_id: str, message: str) -> None:
        session = self.sessions.get(session_id)
        if session is None:
            return
        show_dialog = bool(getattr(session, "stop_result_show_dialog", True))
        preserve_recovery = bool(getattr(session, "pause_after_cleanup", False))
        session.stop_result_show_dialog = True
        session.stop_cleanup_in_progress = False
        session.status = "已暂停" if preserve_recovery else "已停止"
        session.runtime_status = session.status
        if session.stopped_at is None:
            session.stopped_at = datetime.now()
        friendly_message = _format_network_error_message(message)
        session.ended_reason = (
            "用户暂停（停止清理失败，需人工检查）"
            if preserve_recovery
            else "用户手动停止（停止清理失败，需人工检查）"
        )
        if preserve_recovery:
            self._upsert_recoverable_strategy_session(session)
        else:
            self._remove_recoverable_strategy_session(session.session_id)
        self._upsert_session_row(session)
        self._refresh_selected_session_details()
        self._sync_strategy_history_from_session(session)
        self._log_session_message(session, f"停止清理失败：{friendly_message}")
        self._log_session_message(session, "请人工检查当前委托、历史委托与账户持仓。")
        if show_dialog:
            messagebox.showwarning(
                "停止提醒",
                "策略线程已收到停止请求，但停止清理阶段失败。\n\n"
                f"原因：{friendly_message}\n\n"
                "请人工检查：\n- 当前委托是否仍有残留\n- 是否已经成交并留下仓位\n- OKX 托管止损是否仍在",
            )

    def _schedule_stop_cleanup_follow_up_refresh(self) -> None:
        self.root.after(0, lambda: QuantApp._run_stop_cleanup_follow_up_refresh(self))

    def _run_stop_cleanup_follow_up_refresh(self) -> None:
        self.refresh_positions()
        self.refresh_order_views()

    @staticmethod
    def _session_can_be_cleared(session: StrategySession) -> bool:
        return (
            session.status == "已停止"
            and not session.engine.is_running
            and not getattr(session, "stop_cleanup_in_progress", False)
        )

    @staticmethod
    def _next_session_selection_after_clear(
        selected_before: str | None,
        remaining_session_ids: tuple[str, ...] | list[str],
    ) -> str | None:
        if selected_before and selected_before in remaining_session_ids:
            return selected_before
        return remaining_session_ids[0] if remaining_session_ids else None

    @staticmethod
    def _next_history_selection_after_mutation(
        selected_before: str | None,
        remaining_record_ids: tuple[str, ...] | list[str],
    ) -> str | None:
        if selected_before and selected_before in remaining_record_ids:
            return selected_before
        return remaining_record_ids[0] if remaining_record_ids else None

    def clear_stopped_sessions(self) -> None:
        stopped_ids = [
            session_id
            for session_id, session in self.sessions.items()
            if self._session_can_be_cleared(session)
        ]
        if not stopped_ids:
            messagebox.showinfo("提示", "当前没有可清空的已停止策略。")
            return

        confirmed = messagebox.askyesno(
            "确认清空",
            f"确认从运行中策略列表清空 {len(stopped_ids)} 条已停止会话吗？\n\n历史策略记录和独立日志会保留。",
            parent=self.root,
        )
        if not confirmed:
            return

        tree = self.session_tree
        selected_before = tree.selection()[0] if tree.selection() else None
        for session_id in stopped_ids:
            self.sessions.pop(session_id, None)
            if tree.exists(session_id):
                tree.delete(session_id)

        remaining = tuple(tree.get_children())
        next_selection = self._next_session_selection_after_clear(selected_before, remaining)
        if next_selection is not None:
            tree.selection_set(next_selection)
            tree.focus(next_selection)
            tree.see(next_selection)
        self._refresh_selected_session_details()
        self._enqueue_log(f"已从运行中策略列表清空 {len(stopped_ids)} 条已停止会话；历史策略记录保留。")

    def debug_hourly_values(self) -> None:
        symbol = _normalize_symbol_input(self.symbol.get())
        if not symbol:
            messagebox.showerror("提示", "请先选择交易标的")
            return
        ema_period = self._parse_positive_int(self.ema_period.get(), "快线均线周期")
        trend_ema_period = self._parse_positive_int(self.trend_ema_period.get(), "趋势均线周期")
        strategy_id = self._selected_strategy_definition().strategy_id
        entry_reference_ema_period = 0
        if strategy_uses_parameter(strategy_id, "entry_reference_ema_period"):
            entry_reference_ema_period = self._parse_nonnegative_int(
                self.entry_reference_ema_period.get(),
                self._entry_reference_ema_caption(strategy_id),
            )
        if entry_reference_ema_period <= 0:
            entry_reference_ema_period = ema_period
        self._enqueue_log(
            f"正在获取 {symbol} 的 1 小时调试值，快线均线={ema_period}，趋势均线={trend_ema_period}，"
            f"{self._entry_reference_ema_caption(strategy_id)}={entry_reference_ema_period} ..."
        )
        threading.Thread(
            target=self._debug_hourly_values_worker,
            args=(symbol, ema_period, trend_ema_period, entry_reference_ema_period),
            daemon=True,
        ).start()

    def _debug_hourly_values_worker(
        self,
        symbol: str,
        ema_period: int,
        trend_ema_period: int,
        entry_reference_ema_period: int,
    ) -> None:
        try:
            snapshot = fetch_hourly_ema_debug(
                self.client,
                symbol,
                ema_period=ema_period,
                trend_ema_period=trend_ema_period,
                entry_reference_ema_period=entry_reference_ema_period,
            )
            self._enqueue_log(format_hourly_debug(symbol, snapshot))
        except Exception as exc:
            self._enqueue_log(f"获取 1 小时调试值失败：{exc}")

    def _on_strategy_selected(self, *_: object) -> None:
        self._apply_selected_strategy_definition()

    def _apply_selected_strategy_definition(self) -> None:
        definition = self._selected_strategy_definition()
        strategy_id = definition.strategy_id
        bar_combo = getattr(self, "_bar_combo", None)
        if bar_combo is not None:
            if strategy_id == STRATEGY_XZZB_WEEKLY_B_ID:
                bar_combo.configure(values=("1H", "4H", "1D"))
            else:
                bar_combo.configure(values=BAR_OPTIONS)
        for widget in (self._sar_version_label, self._sar_version_combo):
            if strategy_id == "sar_ef":
                widget.grid()
            else:
                widget.grid_remove()
        has_saved_draft = strategy_id in self._strategy_parameter_scope_drafts()
        previous_strategy_id = self._last_strategy_parameter_strategy_id
        if previous_strategy_id and previous_strategy_id != strategy_id:
            self._save_strategy_parameter_draft(previous_strategy_id)
        self._restore_strategy_parameter_draft(strategy_id)
        if strategy_id == STRATEGY_XZZB_WEEKLY_B_ID:
            normalized_bar, confirmation_bar = QuantApp._resolve_xzzb_launcher_timeframes(
                self.symbol.get(), self.bar.get(), self.mtf_filter_bar.get(), normalize_primary=True,
            )
            self.bar.set(normalized_bar)
            self.mtf_filter_bar.set(confirmation_bar)
        if (
            previous_strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
            and strategy_id != STRATEGY_XZZB_WEEKLY_B_ID
            and self.mtf_filter_bar.get() not in BAR_OPTIONS
        ):
            self.mtf_filter_bar.set("1H")
        visibility = build_strategy_widget_visibility(strategy_id, "launcher")
        self.signal_combo["values"] = definition.allowed_signal_labels
        fixed_signal_mode = strategy_fixed_value(strategy_id, "signal_mode")
        if fixed_signal_mode is not None:
            self.signal_mode_label.set(_reverse_lookup_label(SIGNAL_LABEL_TO_VALUE, str(fixed_signal_mode), definition.default_signal_label))
        elif self.signal_mode_label.get() not in definition.allowed_signal_labels:
            self.signal_mode_label.set(definition.default_signal_label)
        if not has_saved_draft:
            self.startup_chase_current_signal.set(False)
            extra_defaults = strategy_ui_extra_defaults(strategy_id, "launcher")
            risk_amount = extra_defaults.get("risk_amount")
            if risk_amount is not None:
                self.risk_amount.set(str(risk_amount))
            order_size = extra_defaults.get("order_size")
            if order_size is not None:
                self.order_size.set(str(order_size))
            poll_seconds = extra_defaults.get("poll_seconds")
            if poll_seconds is not None:
                self.poll_seconds.set(str(poll_seconds))
            trade_mode = extra_defaults.get("trade_mode")
            if trade_mode is not None:
                self.trade_mode_label.set(_reverse_lookup_label(TRADE_MODE_OPTIONS, str(trade_mode), self.trade_mode_label.get()))
            position_mode = extra_defaults.get("position_mode")
            if position_mode is not None:
                self.position_mode_label.set(
                    _reverse_lookup_label(POSITION_MODE_OPTIONS, str(position_mode), self.position_mode_label.get())
                )
            trigger_type = extra_defaults.get("trigger_type")
            if trigger_type is not None:
                self.trigger_type_label.set(
                    _reverse_lookup_label(TRIGGER_TYPE_OPTIONS, str(trigger_type), self.trigger_type_label.get())
                )
            entry_side_mode = extra_defaults.get("entry_side_mode")
            if entry_side_mode is not None:
                self.entry_side_mode_label.set(
                    _reverse_lookup_label(ENTRY_SIDE_MODE_OPTIONS, str(entry_side_mode), self.entry_side_mode_label.get())
                )
            take_profit_mode = extra_defaults.get("take_profit_mode")
            if take_profit_mode is not None:
                self.take_profit_mode_label.set(
                    _reverse_lookup_label(TAKE_PROFIT_MODE_OPTIONS, str(take_profit_mode), self.take_profit_mode_label.get())
                )
            max_entries_per_trend = extra_defaults.get("max_entries_per_trend")
            if max_entries_per_trend is not None:
                self.max_entries_per_trend.set(str(max_entries_per_trend))
            reentry_confirmation_enabled = extra_defaults.get("reentry_confirmation_enabled")
            if reentry_confirmation_enabled is not None:
                self.reentry_confirmation_enabled.set(bool(reentry_confirmation_enabled))
            reentry_confirmation_min_sequence = extra_defaults.get("reentry_confirmation_min_sequence")
            if reentry_confirmation_min_sequence is not None:
                self.reentry_confirmation_min_sequence.set(str(reentry_confirmation_min_sequence))
            reentry_confirmation_ma_type = extra_defaults.get("reentry_confirmation_ma_type")
            if reentry_confirmation_ma_type is not None:
                self.reentry_confirmation_ma_type.set(str(reentry_confirmation_ma_type).upper())
            reentry_confirmation_ma_period = extra_defaults.get("reentry_confirmation_ma_period")
            if reentry_confirmation_ma_period is not None:
                self.reentry_confirmation_ma_period.set(str(reentry_confirmation_ma_period))
            tp_sl_mode = extra_defaults.get("tp_sl_mode")
            if tp_sl_mode is not None:
                self.tp_sl_mode_label.set(_launcher_tp_sl_mode_label(str(tp_sl_mode)))
        self._apply_symbol_specific_defaults_if_needed()
        if strategy_forces_follow_signal(strategy_id):
            self.entry_side_mode_label.set("跟随信号")
        if strategy_forces_local_trade(strategy_id):
            self.tp_sl_mode_label.set("按交易标的价格（本地）")
        show_slope_exit_widgets = strategy_uses_parameter(strategy_id, "ema55_slope_exit_enabled")
        for widget in (
            self._ema55_slope_exit_conditions_caption,
            self._ema55_slope_exit_enabled_check,
        ):
            if show_slope_exit_widgets:
                widget.grid()
            else:
                widget.grid_remove()
        show_btc_slope_short_widgets = strategy_id == STRATEGY_BTC_EMA55_SLOPE_SHORT_ID
        for widget in (
            self._ema55_slope_negative_entry_bars_label,
            self._ema55_slope_negative_entry_bars_entry,
            self._ema55_slope_negative_entry_bars_hint_label,
            self._ema55_slope_lock_profit_enabled_check,
        ):
            if show_btc_slope_short_widgets:
                widget.grid()
            else:
                widget.grid_remove()
        if visibility.show_dynamic_take_profit:
            self._take_profit_mode_label.grid()
            self._take_profit_mode_combo.grid()
            self._max_entries_per_trend_label.grid()
            self._max_entries_per_trend_entry.grid()
            self._dynamic_two_r_break_even_check.grid()
            self._dynamic_first_lock_r_label.grid()
            self._dynamic_first_lock_r_entry.grid()
            self._dynamic_fee_offset_check.grid()
            self._dynamic_fee_offset_hint_label.grid()
            self._time_stop_break_even_check.grid()
            self._time_stop_break_even_bars_label.grid()
            self._time_stop_break_even_bars_entry.grid()
            if strategy_uses_parameter(strategy_id, "trend_ema_close_exit_after_trigger_r_enabled"):
                self._trend_ema_close_exit_after_trigger_r_enabled_check.grid()
                self._trend_ema_close_exit_after_trigger_r_label.grid()
                self._trend_ema_close_exit_after_trigger_r_entry.grid()
                self._trend_ema_close_exit_after_trigger_r_hint_label.grid()
            else:
                self._trend_ema_close_exit_after_trigger_r_enabled_check.grid_remove()
                self._trend_ema_close_exit_after_trigger_r_label.grid_remove()
                self._trend_ema_close_exit_after_trigger_r_entry.grid_remove()
                self._trend_ema_close_exit_after_trigger_r_hint_label.grid_remove()
        else:
            self._take_profit_mode_label.grid_remove()
            self._take_profit_mode_combo.grid_remove()
            self._max_entries_per_trend_label.grid_remove()
            self._max_entries_per_trend_entry.grid_remove()
            self._dynamic_two_r_break_even_check.grid_remove()
            self._ema55_slope_lock_profit_trigger_r_label.grid_remove()
            self._ema55_slope_lock_profit_trigger_r_entry.grid_remove()
            self._dynamic_first_lock_r_label.grid_remove()
            self._dynamic_first_lock_r_entry.grid_remove()
            self._dynamic_fee_offset_check.grid_remove()
            self._dynamic_fee_offset_hint_label.grid_remove()
            self._time_stop_break_even_check.grid_remove()
            self._time_stop_break_even_bars_label.grid_remove()
            self._time_stop_break_even_bars_entry.grid_remove()
            self._trend_ema_close_exit_after_trigger_r_enabled_check.grid_remove()
            self._trend_ema_close_exit_after_trigger_r_label.grid_remove()
            self._trend_ema_close_exit_after_trigger_r_entry.grid_remove()
            self._trend_ema_close_exit_after_trigger_r_hint_label.grid_remove()
        show_lock_profit_trigger_widgets = visibility.show_dynamic_take_profit or show_btc_slope_short_widgets
        for widget in (
            self._ema55_slope_lock_profit_trigger_r_label,
            self._ema55_slope_lock_profit_trigger_r_entry,
        ):
            if show_lock_profit_trigger_widgets:
                widget.grid()
            else:
                widget.grid_remove()
        reentry_widgets = (
            self._reentry_confirmation_enabled_check,
            self._reentry_confirmation_min_sequence_label,
            self._reentry_confirmation_min_sequence_entry,
            self._reentry_confirmation_ma_frame,
        )
        for widget in reentry_widgets:
            if visibility.show_reentry_confirmation:
                widget.grid()
            else:
                widget.grid_remove()
        if visibility.show_startup_chase_window:
            self._startup_chase_window_label.grid()
            self._startup_chase_window_entry.grid()
            self._startup_chase_window_hint_label.grid()
        else:
            self._startup_chase_window_label.grid_remove()
            self._startup_chase_window_entry.grid_remove()
            self._startup_chase_window_hint_label.grid_remove()
        if visibility.show_entry_reference:
            self._entry_reference_ema_label.configure(text=self._entry_reference_ema_caption(strategy_id))
            self._entry_reference_ema_label.grid()
            self._entry_reference_ema_entry.grid()
        else:
            self._entry_reference_ema_label.grid_remove()
            self._entry_reference_ema_entry.grid_remove()
        show_slope_filter_toggle = strategy_uses_parameter(strategy_id, "trend_ema_slope_filter_enabled")
        slope_filter_widgets = (self._trend_slope_filter_enabled_check,)
        for widget in slope_filter_widgets:
            if show_slope_filter_toggle:
                widget.grid()
            else:
                widget.grid_remove()
        slope_widgets = (
            self._slope_threshold_label,
            self._slope_threshold_entry,
            self._slope_threshold_hint_label,
        )
        for widget in slope_widgets:
            if visibility.show_slope_threshold:
                widget.grid()
            else:
                widget.grid_remove()
        if visibility.show_big_ema:
            self._big_ema_label.grid()
            self._big_ema_entry.grid()
        else:
            self._big_ema_label.grid_remove()
            self._big_ema_entry.grid_remove()
        mtf_widgets = (
            self._mtf_filter_bar_label,
            self._mtf_filter_bar_label_row,
            self._mtf_filter_bar_combo,
            self._mtf_filter_fast_ema_label,
            self._mtf_filter_fast_ema_entry,
            self._mtf_filter_slow_ema_label,
            self._mtf_filter_slow_ema_entry,
            self._mtf_reversal_mode_label,
            self._mtf_reversal_mode_combo,
        )
        xzzb_confirmation = strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
        if xzzb_confirmation:
            self._mtf_filter_bar_label.grid_remove()
            self._mtf_filter_bar_label_row.configure(text="XZZB 确认周期")
            self._mtf_filter_bar_label_row.grid()
            self._mtf_filter_bar_combo.configure(values=("1D", "1W"))
            self._mtf_filter_bar_combo.grid()
            for widget in mtf_widgets[3:]:
                widget.grid_remove()
        else:
            for widget in mtf_widgets:
                if visibility.show_mtf_controls:
                    widget.grid()
                else:
                    widget.grid_remove()
            self._mtf_filter_bar_combo.configure(values=BAR_OPTIONS)
        daily_filter_widgets = (
            self._daily_filter_enabled_check,
            self._daily_filter_boundary_label,
            self._daily_filter_boundary_combo,
            self._daily_filter_scope_label,
            self._daily_filter_scope_combo,
            self._daily_filter_mode_caption,
            self._daily_filter_mode_combo,
            self._daily_filter_ma_label,
            self._daily_filter_ma_combo,
            self._daily_filter_period_label,
            self._daily_filter_period_entry,
            self._daily_filter_hint_label,
        )
        for widget in daily_filter_widgets:
            if visibility.show_daily_filter_controls:
                widget.grid()
            else:
                widget.grid_remove()
        atr_percentile_widgets = (
            self._atr_percentile_filter_label,
            self._atr_percentile_filter_entry,
        )
        show_atr_percentile = strategy_uses_parameter(strategy_id, "atr_percentile_filter_max")
        for widget in atr_percentile_widgets:
            if show_atr_percentile:
                widget.grid()
            else:
                widget.grid_remove()
        body_retest_widgets = (
            self._body_retest_breakdown_label,
            self._body_retest_breakdown_entry,
            self._body_retest_retest_label,
            self._body_retest_retest_entry,
            self._body_retest_stop_buffer_label,
            self._body_retest_stop_buffer_entry,
            self._body_retest_body_limit_label,
            self._body_retest_body_limit_entry,
            self._body_retest_watch_bars_label,
            self._body_retest_watch_bars_entry,
        )
        show_body_retest = strategy_uses_parameter(strategy_id, "body_retest_breakdown_atr_multiplier")
        for widget in body_retest_widgets:
            if show_body_retest:
                widget.grid()
            else:
                widget.grid_remove()
        self._set_field_state(self._bar_combo, editable=strategy_is_parameter_editable(strategy_id, "bar", "launcher"))
        self._set_field_state(self._ema_entry, editable=strategy_is_parameter_editable(strategy_id, "ema_period", "launcher"))
        self._set_field_state(self._trend_ema_entry, editable=strategy_is_parameter_editable(strategy_id, "trend_ema_period", "launcher"))
        self._set_field_state(self._big_ema_entry, editable=strategy_is_parameter_editable(strategy_id, "big_ema_period", "launcher"))
        self._set_field_state(self.signal_combo, editable=strategy_is_parameter_editable(strategy_id, "signal_mode", "launcher"))
        self._set_field_state(
            self._mtf_filter_bar_combo,
            editable=xzzb_confirmation or strategy_is_parameter_editable(strategy_id, "mtf_filter_bar", "launcher"),
        )
        self._set_field_state(self._mtf_filter_fast_ema_entry, editable=strategy_is_parameter_editable(strategy_id, "mtf_filter_fast_ema_period", "launcher"))
        self._set_field_state(self._mtf_filter_slow_ema_entry, editable=strategy_is_parameter_editable(strategy_id, "mtf_filter_slow_ema_period", "launcher"))
        self._set_field_state(self._mtf_reversal_mode_combo, editable=strategy_is_parameter_editable(strategy_id, "mtf_reversal_mode", "launcher"))
        self._daily_filter_enabled_check.configure(
            state="normal" if strategy_is_parameter_editable(strategy_id, "daily_filter_enabled", "launcher") else "disabled"
        )
        if hasattr(self, "_trend_slope_filter_enabled_check"):
            self._trend_slope_filter_enabled_check.configure(
                state=(
                    "normal"
                    if strategy_is_parameter_editable(strategy_id, "trend_ema_slope_filter_enabled", "launcher")
                    else "disabled"
                )
            )
        self._set_field_state(
            self._slope_threshold_entry,
            editable=strategy_is_parameter_editable(strategy_id, "trend_ema_slope_filter_min_ratio", "launcher"),
        )
        self._set_field_state(
            self._atr_percentile_filter_entry,
            editable=strategy_is_parameter_editable(strategy_id, "atr_percentile_filter_max", "launcher"),
        )
        self._ema55_slope_lock_profit_enabled_check.configure(
            state=(
                "normal"
                if strategy_is_parameter_editable(strategy_id, "ema55_slope_lock_profit_enabled", "launcher")
                else "disabled"
            )
        )
        self._set_field_state(
            self._ema55_slope_negative_entry_bars_entry,
            editable=strategy_is_parameter_editable(strategy_id, "ema55_slope_negative_entry_bars", "launcher"),
        )
        self._set_field_state(
            self._body_retest_breakdown_entry,
            editable=strategy_is_parameter_editable(
                strategy_id,
                "body_retest_breakdown_atr_multiplier",
                "launcher",
            ),
        )
        self._set_field_state(
            self._body_retest_retest_entry,
            editable=strategy_is_parameter_editable(
                strategy_id,
                "body_retest_retest_atr_multiplier",
                "launcher",
            ),
        )
        self._set_field_state(
            self._body_retest_stop_buffer_entry,
            editable=strategy_is_parameter_editable(
                strategy_id,
                "body_retest_stop_buffer_atr_multiplier",
                "launcher",
            ),
        )
        self._set_field_state(
            self._body_retest_body_limit_entry,
            editable=strategy_is_parameter_editable(
                strategy_id,
                "body_retest_body_atr_limit",
                "launcher",
            ),
        )
        self._set_field_state(
            self._body_retest_watch_bars_entry,
            editable=strategy_is_parameter_editable(
                strategy_id,
                "body_retest_watch_bars",
                "launcher",
            ),
        )
        self._apply_strategy_parameter_fixed_labels(strategy_id)
        if hasattr(self, "_entry_side_mode_combo") and hasattr(self, "_tp_sl_mode_combo"):
            if strategy_forces_follow_signal(strategy_id):
                self._entry_side_mode_combo.configure(values=("跟随信号",), state="disabled")
            else:
                self._entry_side_mode_combo.configure(values=list(ENTRY_SIDE_MODE_OPTIONS.keys()), state="readonly")
            if strategy_forces_local_trade(strategy_id):
                self._tp_sl_mode_combo.configure(values=("按交易标的价格（本地）",), state="disabled")
            else:
                self._tp_sl_mode_combo.configure(values=LAUNCHER_TP_SL_MODE_LABELS, state="readonly")
        if visibility.show_entry_reference and not self.entry_reference_ema_period.get().strip():
            self.entry_reference_ema_period.set("55")
        if visibility.show_reentry_confirmation:
            if not self.reentry_confirmation_min_sequence.get().strip():
                self.reentry_confirmation_min_sequence.set("0")
            if not self.reentry_confirmation_ma_type.get().strip():
                self.reentry_confirmation_ma_type.set("EMA")
            if not self.reentry_confirmation_ma_period.get().strip():
                self.reentry_confirmation_ma_period.set("21")
        if not supports_startup_chase_current_signal(strategy_id):
            self.startup_chase_current_signal.set(False)
        if visibility.show_startup_chase_window and not self.startup_chase_window_seconds.get().strip():
            self.startup_chase_window_seconds.set("0")
        self._last_strategy_parameter_strategy_id = strategy_id
        self._sync_dynamic_take_profit_controls()
        self._sync_btc_ema55_slope_short_controls()
        self._sync_daily_filter_controls()
        QuantApp._sync_entry_side_mode_controls(self)
        self.strategy_summary_text.set(definition.summary)
        self.strategy_rule_text.set(definition.rule_description)
        self.strategy_hint_text.set(definition.parameter_hint)
        self._update_trend_parameter_hint()
        self._update_launch_parameter_hint()
        self._update_dynamic_protection_hint()
        self._on_fixed_order_size_symbol_changed()
        self._schedule_minimum_order_risk_hint_update()

    def _on_strategy_symbol_selected(self, *_: object) -> None:
        self._apply_symbol_specific_defaults_if_needed()

    def _apply_symbol_specific_defaults_if_needed(self) -> None:
        definition = self._selected_strategy_definition()
        defaults = get_strategy_symbol_parameter_defaults(
            definition.strategy_id,
            self.symbol.get(),
            "launcher",
        )
        if not defaults:
            return
        bindings = self._strategy_parameter_bindings()
        for key, value in defaults.items():
            variable = bindings.get(key)
            if variable is None:
                continue
            if key == "signal_mode":
                variable.set(_reverse_lookup_label(SIGNAL_LABEL_TO_VALUE, str(value), definition.default_signal_label))
            elif key == "take_profit_mode":
                variable.set(_reverse_lookup_label(TAKE_PROFIT_MODE_OPTIONS, str(value), self.take_profit_mode_label.get()))
            elif key == "mtf_reversal_mode":
                variable.set(_reverse_lookup_label(MTF_REVERSAL_MODE_OPTIONS, str(value), self.mtf_reversal_mode_label.get()))
            elif key == "dynamic_protection_rules":
                variable.set(json.dumps(dynamic_protection_rules_to_payload(value), ensure_ascii=False))
            elif key.endswith("_type"):
                variable.set(str(value).upper())
            else:
                variable.set(value)
        if hasattr(self, "_rebuild_dynamic_protection_rule_editor"):
            self._rebuild_dynamic_protection_rule_editor()
        self._sync_dynamic_take_profit_controls()
        if hasattr(self, "_sync_btc_ema55_slope_short_controls"):
            self._sync_btc_ema55_slope_short_controls()
        self._sync_daily_filter_controls()
        if hasattr(self, "_sync_trend_slope_filter_controls"):
            self._sync_trend_slope_filter_controls()

    def _sync_dynamic_take_profit_controls(self) -> None:
        if not hasattr(self, "_dynamic_two_r_break_even_check"):
            return
        definition = self._selected_strategy_definition()
        dynamic_tp_eligible = strategy_supports_dynamic_take_profit(definition.strategy_id)
        dynamic_take_profit = (
            dynamic_tp_eligible and TAKE_PROFIT_MODE_OPTIONS.get(self.take_profit_mode_label.get(), "fixed") == "dynamic"
        )
        uses_dynamic_trigger_r = strategy_uses_parameter(
            definition.strategy_id,
            "ema55_slope_lock_profit_trigger_r",
        )
        uses_first_lock_r = strategy_uses_parameter(
            definition.strategy_id,
            "dynamic_first_lock_r",
        )
        self._dynamic_two_r_break_even_check.configure(state="normal" if dynamic_take_profit else "disabled")
        self._ema55_slope_lock_profit_trigger_r_label.configure(
            state="normal" if dynamic_take_profit and uses_dynamic_trigger_r else "disabled"
        )
        self._ema55_slope_lock_profit_trigger_r_entry.configure(
            state="normal" if dynamic_take_profit and uses_dynamic_trigger_r else "disabled"
        )
        self._dynamic_first_lock_r_label.configure(
            state="normal" if dynamic_take_profit and uses_first_lock_r else "disabled"
        )
        self._dynamic_first_lock_r_entry.configure(
            state="normal" if dynamic_take_profit and uses_first_lock_r else "disabled"
        )
        self._dynamic_fee_offset_check.configure(state="normal" if dynamic_take_profit else "disabled")
        self._time_stop_break_even_check.configure(state="normal" if dynamic_take_profit else "disabled")
        self._time_stop_break_even_bars_label.configure(state="normal" if dynamic_take_profit else "disabled")
        self._time_stop_break_even_bars_entry.configure(
            state="normal" if dynamic_take_profit and self.time_stop_break_even_enabled.get() else "disabled"
        )
        trend_exit_enabled = (
            dynamic_take_profit
            and self.trend_ema_close_exit_after_trigger_r_enabled.get()
            and strategy_uses_parameter(definition.strategy_id, "trend_ema_close_exit_after_trigger_r")
        )
        self._trend_ema_close_exit_after_trigger_r_label.configure(
            state="normal" if trend_exit_enabled else "disabled"
        )
        self._trend_ema_close_exit_after_trigger_r_entry.configure(
            state="normal" if trend_exit_enabled else "disabled"
        )
        reentry_supported = strategy_uses_parameter(definition.strategy_id, "reentry_confirmation_enabled")
        reentry_enabled = reentry_supported and bool(self.reentry_confirmation_enabled.get())
        if hasattr(self, "_reentry_confirmation_enabled_check"):
            self._reentry_confirmation_enabled_check.configure(state="normal" if reentry_supported else "disabled")
            self._reentry_confirmation_min_sequence_label.configure(
                state="normal" if reentry_enabled else "disabled"
            )
            self._reentry_confirmation_min_sequence_entry.configure(
                state="normal" if reentry_enabled else "disabled"
            )
            self._reentry_confirmation_ma_type_combo.configure(
                state="readonly" if reentry_enabled else "disabled"
            )
            self._reentry_confirmation_ma_period_entry.configure(
                state="normal" if reentry_enabled else "disabled"
            )
            if hasattr(self, "_reentry_confirmation_rule_prefix"):
                self._reentry_confirmation_rule_prefix.configure(
                    state="normal" if reentry_enabled else "disabled"
                )
            if hasattr(self, "_reentry_confirmation_rule_suffix"):
                self._reentry_confirmation_rule_suffix.configure(
                    state="normal" if reentry_enabled else "disabled"
                )

    def _sync_btc_ema55_slope_short_controls(self) -> None:
        if not hasattr(self, "_ema55_slope_lock_profit_enabled_check"):
            return
        definition = self._selected_strategy_definition()
        if definition.strategy_id != STRATEGY_BTC_EMA55_SLOPE_SHORT_ID:
            return
        enabled = bool(self.ema55_slope_lock_profit_enabled.get())
        self._ema55_slope_lock_profit_trigger_r_label.configure(state="normal" if enabled else "disabled")
        self._set_field_state(self._ema55_slope_lock_profit_trigger_r_entry, editable=enabled)

    def _sync_daily_filter_controls(self) -> None:
        if not hasattr(self, "_daily_filter_enabled_check"):
            return
        enabled = bool(self.daily_filter_enabled.get())
        mode = DAILY_FILTER_MODE_LABEL_TO_VALUE.get(self.daily_filter_mode_label.get(), "disabled")
        mode_active = enabled and mode != "disabled"
        ma_active = mode_active and mode == "close_vs_ma"
        self._set_field_state(self._daily_filter_boundary_combo, editable=mode_active)
        self._set_field_state(self._daily_filter_scope_combo, editable=mode_active)
        self._set_field_state(self._daily_filter_mode_combo, editable=enabled)
        self._set_field_state(self._daily_filter_ma_combo, editable=ma_active)
        self._set_field_state(self._daily_filter_period_entry, editable=ma_active)

    def _sync_trend_slope_filter_controls(self) -> None:
        if not hasattr(self, "_slope_threshold_entry"):
            return
        definition = self._selected_strategy_definition()
        enabled_supported = strategy_uses_parameter(definition.strategy_id, "trend_ema_slope_filter_enabled")
        threshold_supported = strategy_uses_parameter(definition.strategy_id, "trend_ema_slope_filter_min_ratio")
        filter_enabled = (not enabled_supported) or bool(self.trend_ema_slope_filter_enabled.get())
        editable = threshold_supported and filter_enabled
        self._slope_threshold_label.configure(state="normal" if editable else "disabled")
        self._set_field_state(self._slope_threshold_entry, editable=editable)
        self._slope_threshold_hint_label.configure(state="normal" if filter_enabled and threshold_supported else "disabled")

    def _sync_entry_side_mode_controls(self) -> None:
        if not hasattr(self, "_entry_side_mode_combo"):
            return
        definition = self._selected_strategy_definition()
        run_mode = RUN_MODE_OPTIONS.get(self.run_mode_label.get(), "trade")
        tp_sl_mode = TP_SL_MODE_OPTIONS.get(self.tp_sl_mode_label.get(), "exchange")
        if supports_fixed_entry_side_mode(definition.strategy_id, run_mode, tp_sl_mode):
            self._entry_side_mode_combo.configure(values=list(ENTRY_SIDE_MODE_OPTIONS.keys()), state="readonly")
            self.entry_side_mode_hint_text.set("当前模式支持跟随信号、固定买入、固定卖出。")
            if self.entry_side_mode_label.get() not in ENTRY_SIDE_MODE_OPTIONS:
                self.entry_side_mode_label.set("跟随信号")
            return
        self._entry_side_mode_combo.configure(values=("跟随信号",), state="disabled")
        if self.entry_side_mode_label.get() != "跟随信号":
            self.entry_side_mode_label.set("跟随信号")
        self.entry_side_mode_hint_text.set(
            fixed_entry_side_mode_support_reason(definition.strategy_id, run_mode, tp_sl_mode) or "当前模式仅支持跟随信号。"
        )

    def _selected_strategy_definition(self) -> StrategyDefinition:
        strategy_id = self._strategy_name_to_id[self.strategy_name.get()]
        return get_strategy_definition(strategy_id)

    def _config_with_api_environment(self, config: StrategyConfig, api_name: str) -> StrategyConfig:
        profile_environment = self._credential_profile_environment_value(api_name, fallback=str(config.environment or ""))
        if not profile_environment or profile_environment == str(config.environment or "").strip().lower():
            return config
        return replace(config, environment=profile_environment)

    def _validate_strategy_session_environment(self, *, api_name: str, config: StrategyConfig) -> None:
        if str(config.run_mode or "").strip().lower() == "signal_only":
            return
        strategy_environment = str(config.environment or "").strip().lower()
        if strategy_environment not in {"demo", "live"}:
            return
        profile_environment = self._credential_profile_environment_value(api_name)
        if not profile_environment or profile_environment == strategy_environment:
            return
        profile_label = "实盘 live" if profile_environment == "live" else "模拟盘 demo"
        strategy_label = "实盘 live" if strategy_environment == "live" else "模拟盘 demo"
        raise ValueError(
            f"启动被拦截：API 配置 {api_name} 当前保存的是 {profile_label}，"
            f"但策略准备在 {strategy_label} 环境下单。"
            f"请切换到匹配环境的 API，或把策略环境改成 {profile_label} 后再启动。"
        )

    def _confirm_start(self, definition: StrategyDefinition, config: StrategyConfig) -> bool:
        strategy_symbol = self._format_strategy_symbol_display(config.inst_id, config.trade_inst_id)
        risk_value = self.risk_amount.get().strip() or "-"
        fixed_size = self.order_size.get().strip() or "-"
        instrument = self._find_instrument_for_fixed_order_size_hint(
            _normalize_symbol_input(config.trade_inst_id or config.inst_id),
        )
        message = _build_strategy_start_confirmation_message(
            strategy_name=definition.name,
            rule_description=definition.rule_description,
            strategy_symbol=strategy_symbol,
            config=config,
            run_mode_label=self.run_mode_label.get(),
            environment_label=self.environment_label.get(),
            trade_mode_label=self.trade_mode_label.get(),
            position_mode_label=self.position_mode_label.get(),
            signal_mode_label=self.signal_mode_label.get(),
            entry_side_mode_label=self.entry_side_mode_label.get(),
            tp_sl_mode_label=self.tp_sl_mode_label.get(),
            trigger_type_label=self.trigger_type_label.get(),
            take_profit_mode_label=self.take_profit_mode_label.get(),
            risk_value=risk_value,
            fixed_size=fixed_size,
            custom_trigger_symbol=self.local_tp_sl_symbol.get().strip().upper(),
            instrument=instrument,
            api_label=self._current_credential_profile(),
            api_environment_label=self._environment_label_for_profile(self._current_credential_profile()),
        )
        return messagebox.askokcancel(f"确认启动 {definition.name}", message)

    def _collect_inputs(self, definition: StrategyDefinition) -> tuple[Credentials, StrategyConfig]:
        api_key = self.api_key.get().strip()
        secret_key = self.secret_key.get().strip()
        passphrase = self.passphrase.get().strip()
        symbol = _normalize_symbol_input(self.symbol.get())
        trade_symbol = symbol
        local_tp_sl_symbol = _normalize_symbol_input(self.local_tp_sl_symbol.get()) or None
        tp_sl_mode = TP_SL_MODE_OPTIONS[self.tp_sl_mode_label.get()]
        run_mode = RUN_MODE_OPTIONS[self.run_mode_label.get()]
        entry_side_mode = ENTRY_SIDE_MODE_OPTIONS[self.entry_side_mode_label.get()]
        if not supports_fixed_entry_side_mode(definition.strategy_id, run_mode, tp_sl_mode):
            entry_side_mode = "follow_signal"
        strategy_id = definition.strategy_id
        bar_value = str(self._resolve_strategy_parameter_value(strategy_id, "bar", self.bar.get())).strip()
        atr_period_value = self._parse_positive_int(self.atr_period.get(), "ATR 周期")
        effective_signal_mode = resolve_dynamic_signal_mode(
            strategy_id,
            normalize_signal_mode_value(self.signal_mode_label.get(), definition.default_signal_mode),
        )
        fixed_signal_mode = strategy_fixed_value(strategy_id, "signal_mode")
        if fixed_signal_mode is not None:
            effective_signal_mode = str(fixed_signal_mode)
        risk_amount = self._parse_optional_positive_decimal(self.risk_amount.get(), "风险金")
        order_size = self._parse_optional_nonnegative_decimal_input(self.order_size.get(), "固定数量") or Decimal("0")
        max_entries_per_trend = self._parse_nonnegative_int(self.max_entries_per_trend.get(), "每波最多开仓次数")
        startup_chase_window_seconds = 0
        entry_reference_ema_period = 0
        mtf_filter_bar = None
        mtf_filter_fast_ema_period = 21
        mtf_filter_slow_ema_period = 55
        mtf_reversal_mode = "block_new_entries"
        daily_filter_enabled = False
        daily_filter_boundary = "exchange"
        daily_filter_mode = "disabled"
        daily_filter_scope = "both"
        daily_filter_ma_type = "ema"
        daily_filter_period = 5
        reentry_confirmation_enabled = False
        reentry_confirmation_min_sequence = 0
        reentry_confirmation_ma_type = "ema"
        reentry_confirmation_ma_period = 21
        if strategy_uses_parameter(strategy_id, "entry_reference_ema_period"):
            entry_reference_ema_period = self._parse_nonnegative_int(
                self.entry_reference_ema_period.get(),
                self._entry_reference_ema_caption(strategy_id),
            )
        if strategy_id == STRATEGY_XZZB_WEEKLY_B_ID:
            bar_value, mtf_filter_bar = QuantApp._resolve_xzzb_launcher_timeframes(
                symbol, bar_value, self.mtf_filter_bar.get(), normalize_primary=False,
            )
            if atr_period_value not in (10, 14, 15, 20):
                raise ValueError("XZZB B 实盘 ATR 周期仅支持 10、14、15、20")
        elif strategy_uses_parameter(strategy_id, "mtf_filter_bar"):
            mtf_filter_bar = str(
                self._resolve_strategy_parameter_value(strategy_id, "mtf_filter_bar", self.mtf_filter_bar.get())
            ).strip()
        if strategy_uses_parameter(strategy_id, "mtf_filter_fast_ema_period"):
            mtf_filter_fast_ema_period = int(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "mtf_filter_fast_ema_period",
                    self._parse_positive_int(self.mtf_filter_fast_ema_period.get(), "高周期快EMA"),
                )
            )
        if strategy_uses_parameter(strategy_id, "mtf_filter_slow_ema_period"):
            mtf_filter_slow_ema_period = int(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "mtf_filter_slow_ema_period",
                    self._parse_positive_int(self.mtf_filter_slow_ema_period.get(), "高周期慢EMA"),
                )
            )
        if strategy_uses_parameter(strategy_id, "mtf_reversal_mode"):
            mtf_reversal_mode = str(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "mtf_reversal_mode",
                    MTF_REVERSAL_MODE_OPTIONS.get(self.mtf_reversal_mode_label.get(), "block_new_entries"),
                )
            )
        if strategy_uses_parameter(strategy_id, "daily_filter_enabled"):
            daily_filter_enabled = bool(self.daily_filter_enabled.get())
            daily_filter_boundary = str(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "daily_filter_boundary",
                    DAILY_FILTER_BOUNDARY_LABEL_TO_VALUE.get(self.daily_filter_boundary_label.get(), "exchange"),
                )
            )
            daily_filter_mode = str(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "daily_filter_mode",
                    DAILY_FILTER_MODE_LABEL_TO_VALUE.get(self.daily_filter_mode_label.get(), "disabled"),
                )
            )
            daily_filter_scope = str(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "daily_filter_scope",
                    DAILY_FILTER_SCOPE_LABEL_TO_VALUE.get(self.daily_filter_scope_label.get(), "both"),
                )
            )
            daily_filter_ma_type = str(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "daily_filter_ma_type",
                    self.daily_filter_ma_type.get().strip().lower(),
                )
            )
            if daily_filter_mode == "close_vs_ma":
                daily_filter_period = int(
                    self._resolve_strategy_parameter_value(
                        strategy_id,
                        "daily_filter_period",
                        self._parse_positive_int(self.daily_filter_period.get(), "日线均线周期"),
                    )
                )
        if strategy_uses_parameter(strategy_id, "reentry_confirmation_enabled"):
            reentry_confirmation_enabled = bool(self.reentry_confirmation_enabled.get())
            reentry_confirmation_ma_type = str(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "reentry_confirmation_ma_type",
                    self.reentry_confirmation_ma_type.get().strip().lower(),
                )
            )
            reentry_confirmation_ma_period = int(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "reentry_confirmation_ma_period",
                    self._parse_positive_int(self.reentry_confirmation_ma_period.get(), "再开仓确认均线周期"),
                )
            )
            if reentry_confirmation_enabled:
                reentry_confirmation_min_sequence = int(
                    self._resolve_strategy_parameter_value(
                        strategy_id,
                        "reentry_confirmation_min_sequence",
                        self._parse_positive_int(self.reentry_confirmation_min_sequence.get(), "再开仓确认起始次数"),
                    )
                )
        if strategy_uses_startup_chase_window(strategy_id):
            startup_chase_window_seconds = parse_nonnegative_duration_seconds(
                self.startup_chase_window_seconds.get(),
                field_name="启动追单窗口",
            )
        startup_chase_current_signal = (
            bool(self.startup_chase_current_signal.get())
            if supports_startup_chase_current_signal(strategy_id)
            else False
        )
        trend_ema_slope_filter_enabled = True
        if strategy_uses_parameter(strategy_id, "trend_ema_slope_filter_enabled"):
            trend_ema_slope_filter_enabled = bool(self.trend_ema_slope_filter_enabled.get())
        trend_ema_slope_filter_min_ratio = Decimal("0")
        if strategy_uses_parameter(strategy_id, "trend_ema_slope_filter_min_ratio"):
            try:
                trend_ema_slope_filter_min_ratio = Decimal(self.trend_ema_slope_filter_min_ratio.get().strip() or "0")
            except InvalidOperation as exc:
                raise ValueError("趋势线斜率阈值不是有效数字") from exc
            if trend_ema_slope_filter_min_ratio > 0:
                raise ValueError("趋势线斜率阈值必须小于或等于 0")
        ema55_slope_lock_profit_enabled = False
        ema55_slope_negative_entry_bars = 1
        if strategy_id == STRATEGY_BTC_EMA55_SLOPE_SHORT_ID:
            ema55_slope_lock_profit_enabled = bool(self.ema55_slope_lock_profit_enabled.get())
            ema55_slope_negative_entry_bars = self._parse_positive_int(
                self.ema55_slope_negative_entry_bars.get() or "1",
                "连续负斜率根数",
            )
        atr_percentile_filter_max = Decimal("0")
        body_retest_breakdown_atr_multiplier = Decimal("0.2")
        body_retest_retest_atr_multiplier = Decimal("0.3")
        body_retest_stop_buffer_atr_multiplier = Decimal("0.3")
        body_retest_body_atr_limit = Decimal("1.0")
        body_retest_watch_bars = 6
        if strategy_uses_parameter(strategy_id, "atr_percentile_filter_max"):
            atr_percentile_filter_max = self._parse_nonnegative_decimal(
                self.atr_percentile_filter_max.get(),
                "ATR percentile max",
            )
        if strategy_uses_parameter(strategy_id, "body_retest_breakdown_atr_multiplier"):
            body_retest_breakdown_atr_multiplier = self._parse_nonnegative_decimal(
                self.body_retest_breakdown_atr_multiplier.get(),
                "Breakdown ATR",
            )
        if strategy_uses_parameter(strategy_id, "body_retest_retest_atr_multiplier"):
            body_retest_retest_atr_multiplier = self._parse_nonnegative_decimal(
                self.body_retest_retest_atr_multiplier.get(),
                "Retest ATR",
            )
        if strategy_uses_parameter(strategy_id, "body_retest_stop_buffer_atr_multiplier"):
            body_retest_stop_buffer_atr_multiplier = self._parse_nonnegative_decimal(
                self.body_retest_stop_buffer_atr_multiplier.get(),
                "Stop buffer ATR",
            )
        if strategy_uses_parameter(strategy_id, "body_retest_body_atr_limit"):
            body_retest_body_atr_limit = self._parse_nonnegative_decimal(
                self.body_retest_body_atr_limit.get(),
                "Body ATR limit",
            )
        if strategy_uses_parameter(strategy_id, "body_retest_watch_bars"):
            body_retest_watch_bars = self._parse_nonnegative_int(
                self.body_retest_watch_bars.get(),
                "Watch bars",
            )

        if not api_key or not secret_key or not passphrase:
            raise ValueError("请先在 菜单 > 设置 > API 与通知设置 中填写 API 凭证")
        if not symbol:
            raise ValueError("请选择交易标的")
        if run_mode == "trade":
            if tp_sl_mode == "exchange":
                if trade_symbol != symbol:
                    raise ValueError("OKX 托管止盈止损只支持同一交易标的")
                if infer_inst_type(trade_symbol) != "SWAP":
                    raise ValueError("OKX 托管止盈止损当前只支持永续合约")
            if tp_sl_mode == "local_custom" and not local_tp_sl_symbol:
                raise ValueError("已选择自定义本地止盈止损，请填写触发标的")
            if risk_amount is None and order_size <= 0:
                raise ValueError("交易并下单模式下，风险金和固定数量至少填写一个")

        notification_config = self._collect_notification_config(validate_if_enabled=True)
        if run_mode == "signal_only":
            if not notification_config.enabled:
                raise ValueError("只发信号邮件模式需要先在设置里启用邮件通知")
            if not notification_config.notify_signals:
                raise ValueError("只发信号邮件模式需要勾选“信号邮件”")

        if strategy_forces_local_trade(strategy_id):
            trade_symbol = symbol
            local_tp_sl_symbol = symbol
            tp_sl_mode = "local_trade"
        fixed_risk_amount = strategy_ui_fixed_extra_value(strategy_id, "risk_amount", "launcher")
        if fixed_risk_amount is not None:
            risk_amount = Decimal(str(fixed_risk_amount))
        fixed_order_size = strategy_ui_fixed_extra_value(strategy_id, "order_size", "launcher")
        if fixed_order_size is not None:
            order_size = Decimal(str(fixed_order_size))
        if strategy_forces_follow_signal(strategy_id):
            entry_side_mode = "follow_signal"

        credentials = Credentials(
            api_key=api_key,
            secret_key=secret_key,
            passphrase=passphrase,
            profile_name=self._current_credential_profile(),
        )
        raw_take_profit_mode = str(self.take_profit_mode_label.get()).strip()
        resolved_take_profit_mode = (
            "fixed"
            if strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
            else TAKE_PROFIT_MODE_OPTIONS.get(
                raw_take_profit_mode,
                raw_take_profit_mode if raw_take_profit_mode in {"fixed", "dynamic"} else "dynamic",
            )
        )
        config = StrategyConfig(
            inst_id=symbol,
            bar=bar_value,
            ema_type=str(
                self._resolve_strategy_parameter_value(strategy_id, "ema_type", self.ema_type.get().strip().lower())
            ),
            ema_period=int(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "ema_period",
                    self._parse_positive_int(self.ema_period.get(), "快线均线周期"),
                )
            ),
            trend_ema_type=str(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "trend_ema_type",
                    self.trend_ema_type.get().strip().lower(),
                )
            ),
            trend_ema_period=int(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "trend_ema_period",
                    self._parse_positive_int(self.trend_ema_period.get(), "趋势均线周期"),
                )
            ),
            big_ema_period=int(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "big_ema_period",
                    self._parse_positive_int(self.big_ema_period.get(), "EMA大周期"),
                )
            ),
            mtf_filter_bar=mtf_filter_bar,
            entry_reference_ema_type=str(
                self._resolve_strategy_parameter_value(
                    strategy_id,
                    "entry_reference_ema_type",
                    self.entry_reference_ema_type.get().strip().lower(),
                )
            ),
            entry_reference_ema_period=entry_reference_ema_period,
            reentry_confirmation_enabled=reentry_confirmation_enabled,
            reentry_confirmation_min_sequence=reentry_confirmation_min_sequence,
            reentry_confirmation_ma_type=reentry_confirmation_ma_type,
            reentry_confirmation_ma_period=reentry_confirmation_ma_period,
            sar_version=self.sar_version.get() if strategy_id == "sar_ef" else "E",
            atr_period=atr_period_value,
            atr_stop_multiplier=(
                Decimal("0")
                if strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
                else
                self._parse_nonnegative_decimal(self.stop_atr.get(), "初始止损 ATR 倍数")
                if is_triple_ema_strategy(strategy_id) or strategy_id == "sar_ef"
                else self._parse_positive_decimal(self.stop_atr.get(), "止损 ATR 倍数")
            ),
            atr_take_multiplier=(
                Decimal("0")
                if strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
                else
                Decimal("1")
                if is_triple_ema_strategy(strategy_id)
                else self._parse_nonnegative_decimal(self.take_atr.get(), "止盈 ATR 倍数")
                if strategy_id == "sar_ef"
                else self._parse_positive_decimal(self.take_atr.get(), "止盈 ATR 倍数")
            ),
            order_size=order_size,
            trade_mode=TRADE_MODE_OPTIONS[self.trade_mode_label.get()],
            signal_mode=effective_signal_mode,
            position_mode=(
                "net"
                if strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
                else POSITION_MODE_OPTIONS[self.position_mode_label.get()]
            ),
            environment=ENV_OPTIONS[self.environment_label.get()],
            tp_sl_trigger_type=TRIGGER_TYPE_OPTIONS[self.trigger_type_label.get()],
            strategy_id=strategy_id,
            poll_seconds=float(self._parse_positive_decimal(self.poll_seconds.get(), "轮询秒数")),
            risk_amount=risk_amount,
            trade_inst_id=trade_symbol,
            tp_sl_mode=tp_sl_mode,
            local_tp_sl_inst_id=local_tp_sl_symbol,
            entry_side_mode=entry_side_mode,
            run_mode=run_mode,
            take_profit_mode=resolved_take_profit_mode,
            max_entries_per_trend=max_entries_per_trend,
            trend_ema_slope_filter_enabled=trend_ema_slope_filter_enabled,
            trend_ema_slope_filter_min_ratio=trend_ema_slope_filter_min_ratio,
            atr_percentile_filter_max=atr_percentile_filter_max,
            body_retest_breakdown_atr_multiplier=body_retest_breakdown_atr_multiplier,
            body_retest_retest_atr_multiplier=body_retest_retest_atr_multiplier,
            body_retest_stop_buffer_atr_multiplier=body_retest_stop_buffer_atr_multiplier,
            body_retest_body_atr_limit=body_retest_body_atr_limit,
            body_retest_watch_bars=body_retest_watch_bars,
            daily_filter_enabled=daily_filter_enabled,
            daily_filter_bar="1D",
            daily_filter_boundary=daily_filter_boundary,
            daily_filter_mode=daily_filter_mode,
            daily_filter_scope=daily_filter_scope,
            daily_filter_ma_type=daily_filter_ma_type,
            daily_filter_period=daily_filter_period,
            runtime_gate_enabled=bool(getattr(self, "runtime_gate_enabled", None).get())
            if getattr(self, "runtime_gate_enabled", None) is not None
            else False,
            runtime_gate_inst_id=None,
            runtime_gate_bar=(
                str(getattr(self, "runtime_gate_bar", None).get() or "4H").strip() or "4H"
                if getattr(self, "runtime_gate_bar", None) is not None
                else "4H"
            ),
            runtime_gate_ma_type=(
                str(getattr(self, "runtime_gate_ma_type", None).get() or "EMA").strip().lower() or "ema"
                if getattr(self, "runtime_gate_ma_type", None) is not None
                else "ema"
            ),
            runtime_gate_period=(
                self._parse_nonnegative_int(
                    getattr(self, "runtime_gate_period", None).get() or "0",
                    "行情运行条件均线周期",
                )
                if getattr(self, "runtime_gate_period", None) is not None
                else 0
            ),
            startup_chase_current_signal=startup_chase_current_signal,
            startup_chase_window_seconds=startup_chase_window_seconds
            if strategy_uses_startup_chase_window(strategy_id)
            else 0,
            ema55_slope_exit_enabled=bool(self.ema55_slope_exit_enabled.get())
            if strategy_uses_parameter(strategy_id, "ema55_slope_exit_enabled")
            else True,
            ema55_slope_lock_profit_enabled=ema55_slope_lock_profit_enabled,
            dynamic_break_even_trigger_r=max(
                self._parse_positive_int(self.dynamic_break_even_trigger_r.get() or "2", "保本触发R"),
                1,
            )
            if strategy_uses_parameter(strategy_id, "dynamic_break_even_trigger_r")
            else 2,
            ema55_slope_lock_profit_trigger_r=max(
                self._parse_positive_int(self.ema55_slope_lock_profit_trigger_r.get() or "5", "移动止盈触发R"),
                2,
            )
            if strategy_uses_parameter(strategy_id, "ema55_slope_lock_profit_trigger_r")
            else 2,
            ema55_slope_negative_entry_bars=ema55_slope_negative_entry_bars,
            dynamic_first_lock_r=max(
                self._parse_nonnegative_int(self.dynamic_first_lock_r.get() or "0", "首档锁盈R"),
                0,
            )
            if strategy_uses_parameter(strategy_id, "dynamic_first_lock_r")
            else 0,
            dynamic_trailing_step_r=max(
                self._parse_positive_int(self.dynamic_trailing_step_r.get() or "1", "移动步长R"),
                1,
            )
            if strategy_uses_parameter(strategy_id, "dynamic_trailing_step_r")
            else 1,
            dynamic_two_r_break_even=self.dynamic_two_r_break_even.get()
            if strategy_supports_dynamic_take_profit(strategy_id)
            else False,
            dynamic_fee_offset_enabled=self.dynamic_fee_offset_enabled.get()
            if strategy_supports_dynamic_take_profit(strategy_id)
            else False,
            time_stop_break_even_enabled=self.time_stop_break_even_enabled.get()
            if strategy_supports_dynamic_take_profit(strategy_id)
            else False,
            time_stop_break_even_bars=(
                self._parse_positive_int(self.time_stop_break_even_bars.get(), "时间保本K线数")
                if strategy_supports_dynamic_take_profit(strategy_id)
                and self.time_stop_break_even_enabled.get()
                else 0
            ),
            trend_ema_close_exit_after_trigger_r_enabled=self.trend_ema_close_exit_after_trigger_r_enabled.get()
            if strategy_uses_parameter(strategy_id, "trend_ema_close_exit_after_trigger_r_enabled")
            else False,
            trend_ema_close_exit_after_trigger_r=(
                self._parse_positive_int(self.trend_ema_close_exit_after_trigger_r.get(), "趋势EMA平仓触发R")
                if strategy_uses_parameter(strategy_id, "trend_ema_close_exit_after_trigger_r")
                else 5
            ),
        )
        return credentials, config

    def _refresh_global_email_toggle_text(self) -> None:
        self.global_email_toggle_text.set("发邮件：开" if self.notify_enabled.get() else "发邮件：关")

    def _set_session_email_runtime_policy(
        self,
        session_id: str,
        *,
        session_enabled: bool | None = None,
    ) -> None:
        """Cache email switches on the UI thread for strategy-worker reads."""
        normalized_session_id = str(session_id or "").strip()
        if not normalized_session_id:
            return
        try:
            global_enabled = bool(self.notify_enabled.get())
            signals_enabled = bool(self.notify_signals.get())
            trade_fills_enabled = bool(self.notify_trade_fills.get())
            errors_enabled = bool(self.notify_errors.get())
        except Exception:
            return
        if session_enabled is None:
            session = getattr(self, "sessions", {}).get(normalized_session_id)
            session_enabled = bool(getattr(session, "email_notifications_enabled", True)) if session else True
        policy = (
            global_enabled,
            signals_enabled,
            trade_fills_enabled,
            errors_enabled,
            bool(session_enabled),
        )
        cache = getattr(self, "_email_runtime_policy_by_session", None)
        if not isinstance(cache, dict):
            return
        lock = getattr(self, "_email_runtime_policy_lock", None)
        if lock is None:
            cache[normalized_session_id] = policy
            return
        with lock:
            cache[normalized_session_id] = policy

    def _refresh_email_runtime_policy_cache(self) -> None:
        for session_id, session in getattr(self, "sessions", {}).items():
            self._set_session_email_runtime_policy(
                session_id,
                session_enabled=bool(getattr(session, "email_notifications_enabled", True)),
            )

    def _session_email_logger(self, session: StrategySession):
        return self._make_session_logger(
            session.session_id,
            session.strategy_name,
            session.symbol,
            session.api_name,
            session.log_file_path,
        )

    def _refresh_running_session_email_notifiers(self) -> None:
        """Hot-apply sender/recipient settings without restarting strategies."""
        for session in list(getattr(self, "sessions", {}).values()):
            try:
                config = self._collect_notification_config(
                    validate_if_enabled=False,
                    api_profile_name=session.api_name,
                )
            except Exception as exc:
                self._enqueue_log(f"会话 {session.session_id} 邮件配置热更新失败：{exc}")
                continue
            logger = self._session_email_logger(session)
            engine = getattr(session, "engine", None)
            notifier = getattr(engine, "_notifier", None)
            if isinstance(notifier, EmailNotifier):
                notifier.update_config(config, logger=logger)
                continue
            setter = getattr(engine, "set_notifier", None)
            if not callable(setter):
                continue
            setter(
                EmailNotifier(
                    config,
                    logger=logger,
                    delivery_policy=lambda kind, sid=session.session_id: self._session_email_runtime_enabled(sid, kind),
                )
            )

    def _session_email_runtime_enabled(self, session_id: str, kind: str) -> bool:
        normalized_session_id = str(session_id or "").strip()
        cache = getattr(self, "_email_runtime_policy_by_session", None)
        if not isinstance(cache, dict):
            return False
        lock = getattr(self, "_email_runtime_policy_lock", None)
        if lock is None:
            policy = cache.get(normalized_session_id)
        else:
            with lock:
                policy = cache.get(normalized_session_id)
        if not policy:
            return False
        global_enabled, signals_enabled, trade_fills_enabled, errors_enabled, session_enabled = policy
        if not global_enabled or not session_enabled:
            return False
        if kind == "signal":
            return signals_enabled
        if kind == "trade_fill":
            return trade_fills_enabled
        if kind == "error":
            return errors_enabled
        return True

    def _session_email_status_label(self, session: StrategySession) -> str:
        if not self.notify_enabled.get():
            return "总关"
        return "开" if bool(getattr(session, "email_notifications_enabled", True)) else "关"

    def toggle_global_email_notifications(self) -> None:
        enabled = not self.notify_enabled.get()
        self.notify_enabled.set(enabled)
        refresh_policy_cache = getattr(self, "_refresh_email_runtime_policy_cache", None)
        if callable(refresh_policy_cache):
            refresh_policy_cache()
        self._refresh_global_email_toggle_text()
        self._refresh_running_session_tree()
        self._refresh_selected_session_details()
        self._save_notification_settings_now(silent=True)
        self._enqueue_log(f"已{'开启' if enabled else '关闭'}全局发邮件。")

    def _set_selected_session_email_notifications(self, enabled: bool) -> None:
        session = self._selected_session()
        if session is None:
            messagebox.showinfo("提示", "请先选择一个运行中策略。", parent=self.root)
            return
        set_policy = getattr(self, "_set_session_email_runtime_policy", None)
        if callable(set_policy):
            set_policy(session.session_id, session_enabled=enabled)
        current = bool(getattr(session, "email_notifications_enabled", True))
        if current == enabled:
            status_text = "开启" if enabled else "关闭"
            self._enqueue_log(f"会话 {session.session_id} 发邮件已是{status_text}状态。")
            return
        session.email_notifications_enabled = enabled
        self._upsert_session_row(session)
        self._refresh_selected_session_details()
        self._enqueue_log(f"已{'开启' if enabled else '关闭'}会话 {session.session_id} 发邮件。")

    def enable_selected_session_email_notifications(self) -> None:
        self._set_selected_session_email_notifications(True)

    def disable_selected_session_email_notifications(self) -> None:
        self._set_selected_session_email_notifications(False)

    def _build_session_notifier(
        self,
        config: StrategyConfig,
        session_id: str,
        api_profile_name: str | None = None,
    ) -> EmailNotifier | None:
        notification_config = self._collect_notification_config(
            validate_if_enabled=True,
            api_profile_name=api_profile_name,
        )
        self._set_session_email_runtime_policy(session_id)
        return EmailNotifier(
            notification_config,
            logger=self._make_system_logger(f"邮件 {config.strategy_id}"),
            delivery_policy=lambda kind, sid=session_id: self._session_email_runtime_enabled(sid, kind),
        )

    def _collect_notification_config(
        self,
        *,
        validate_if_enabled: bool,
        api_profile_name: str | None = None,
        use_global_sender: bool = False,
    ) -> EmailNotificationConfig:
        smtp_port = self._parse_optional_port(self.smtp_port.get())
        recipients = tuple(self._split_recipients(self.recipient_emails.get()))
        sender_email = self.sender_email.get().strip()
        # Keep the legacy setting name for compatibility with settings.json,
        # but treat its value as an additional recipient. The authenticated
        # mailbox remains the sole sender for every API profile.
        api_recipient = "" if use_global_sender else self._resolved_api_sender_email_override(api_profile_name)
        if api_recipient:
            known_recipients = {item.casefold() for item in recipients}
            for recipient in self._split_recipients(api_recipient):
                if recipient.casefold() not in known_recipients:
                    recipients += (recipient,)
                    known_recipients.add(recipient.casefold())
        config = EmailNotificationConfig(
            enabled=self.notify_enabled.get(),
            smtp_host=self.smtp_host.get().strip(),
            smtp_port=smtp_port,
            smtp_username=self.smtp_username.get().strip(),
            smtp_password=self.smtp_password.get(),
            sender_email=sender_email,
            recipient_emails=recipients,
            sender_label=self.sender_label.get().strip(),
            use_ssl=self.use_ssl.get(),
            notify_trade_fills=self.notify_trade_fills.get(),
            notify_signals=self.notify_signals.get(),
            notify_errors=self.notify_errors.get(),
        )
        if validate_if_enabled and config.enabled:
            if not config.smtp_host:
                raise ValueError("已启用邮件通知，请填写 SMTP 主机")
            if not recipients:
                raise ValueError("已启用邮件通知，请填写至少一个收件邮箱")
            if not (config.sender_email or config.smtp_username):
                raise ValueError("已启用邮件通知，请填写发件邮箱或 SMTP 用户名")
        return config

    def _build_notifier(self, config: StrategyConfig, api_profile_name: str | None = None) -> EmailNotifier | None:
        notification_config = self._collect_notification_config(
            validate_if_enabled=True,
            api_profile_name=api_profile_name,
        )
        if not notification_config.enabled:
            return None
        return EmailNotifier(
            notification_config,
            logger=self._make_system_logger(f"邮件 {config.strategy_id}"),
        )

    def _build_signal_monitor_notifier(self, api_profile_name: str | None = None) -> EmailNotifier | None:
        notification_config = self._collect_notification_config(
            validate_if_enabled=True,
            api_profile_name=api_profile_name,
        )
        if not notification_config.enabled:
            return None
        return EmailNotifier(notification_config, logger=self._make_system_logger("邮件 信号监控"))

    def _build_strategy_status_email_notifier(self) -> EmailNotifier | None:
        notification_config = self._collect_notification_config(
            validate_if_enabled=True,
            use_global_sender=True,
        )
        if not notification_config.enabled:
            return None
        return EmailNotifier(notification_config, logger=self._make_system_logger("邮件 策略运行状态"))

    def _queue_strategy_status_email(
        self,
        *,
        scheduled_for: datetime,
        generated_at: datetime,
        is_test: bool,
    ) -> bool:
        notifier = self._build_strategy_status_email_notifier()
        if notifier is None:
            self._enqueue_log("策略状态邮件已跳过：当前未启用邮件通知。")
            return False
        content = build_strategy_status_email(
            self._strategy_status_email_rows(),
            scheduled_for=scheduled_for,
            generated_at=generated_at,
            is_test=is_test,
            edition=APP_DISTRIBUTION,
        )
        notifier.notify_async(content.subject, content.body, html_body=content.html_body)
        kind = "测试" if is_test else "定时"
        self._enqueue_log(f"已提交策略状态{kind}邮件发送请求：{content.subject}")
        return True

    def send_strategy_status_test_email(self) -> None:
        now = datetime.now()
        parent = self._settings_window or self.root
        try:
            queued = self._queue_strategy_status_email(
                scheduled_for=now,
                generated_at=now,
                is_test=True,
            )
        except Exception as exc:
            messagebox.showerror("策略状态测试邮件失败", str(exc), parent=parent)
            return
        if not queued:
            messagebox.showinfo("提示", "当前未启用邮件通知。", parent=parent)
            return
        messagebox.showinfo("提示", "策略状态测试邮件已提交，请检查收件箱。", parent=parent)

    def _start_strategy_status_email_scheduler(self) -> None:
        self._strategy_status_email_last_check_at = datetime.now()
        self._strategy_status_email_closing = False
        self._strategy_status_email_job = self.root.after(30_000, self._run_strategy_status_email_tick)

    def _run_strategy_status_email_tick(self, now: datetime | None = None) -> None:
        current = now or datetime.now()
        previous = getattr(self, "_strategy_status_email_last_check_at", None)
        self._strategy_status_email_last_check_at = current
        try:
            scheduled_for = latest_due_status_email_slot(previous, current)
            if scheduled_for is not None and claim_status_email_slot(
                scheduled_for,
                now=current,
                logger=self._enqueue_log,
            ):
                self._queue_strategy_status_email(
                    scheduled_for=scheduled_for,
                    generated_at=current,
                    is_test=False,
                )
        except Exception as exc:
            self._enqueue_log(f"策略状态定时邮件触发失败：{exc}")
        finally:
            self._strategy_status_email_job = None
            if not getattr(self, "_strategy_status_email_closing", False):
                self._strategy_status_email_job = self.root.after(30_000, self._run_strategy_status_email_tick)

    def _stop_strategy_status_email_scheduler(self) -> None:
        self._strategy_status_email_closing = True
        job = getattr(self, "_strategy_status_email_job", None)
        self._strategy_status_email_job = None
        if job is None:
            return
        try:
            self.root.after_cancel(job)
        except Exception:
            pass

    def send_test_email(self) -> None:
        try:
            notifier = self._build_signal_monitor_notifier(self._current_credential_profile())
        except Exception as exc:
            messagebox.showerror("测试邮件失败", str(exc), parent=self._settings_window or self.root)
            return

        if notifier is None:
            messagebox.showinfo("提示", "当前未启用邮件通知。", parent=self._settings_window or self.root)
            return

        subject = f"[QQOKX] 测试邮件 | {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        body = "\n".join(
            [
                "这是一封来自 QQOKX 的测试邮件。",
                f"当前环境：{self.environment_label.get()}",
                f"发送时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            ]
        )
        notifier.send_signal(
            strategy_name="测试邮件",
            config=StrategyConfig(
                inst_id=self.symbol.get().strip().upper() or "-",
                bar=self.bar.get().strip() or "-",
                ema_period=0,
                atr_period=0,
                atr_stop_multiplier=Decimal("0"),
                atr_take_multiplier=Decimal("0"),
                order_size=Decimal("0"),
                trade_mode=RUN_MODE_OPTIONS[self.run_mode_label.get()],
                signal_mode="both",
                position_mode=POSITION_MODE_OPTIONS[self.position_mode_label.get()],
                environment=ENV_OPTIONS[self.environment_label.get()],
                tp_sl_trigger_type=TRIGGER_TYPE_OPTIONS[self.trigger_type_label.get()],
            ),
            signal="long",
            trigger_symbol=self.symbol.get().strip().upper() or "-",
            entry_reference="-",
            reason="仅用于验证邮件通道",
            api_name=self._current_credential_profile(),
            session_id="TEST",
            trader_id="",
            direction_label=self.direction_label.get() if hasattr(self, "direction_label") else "",
            run_mode_label=self.run_mode_label.get(),
        )
        self._enqueue_log("已提交测试邮件发送请求。")
        messagebox.showinfo("提示", "测试邮件已提交，请检查收件箱。", parent=self._settings_window or self.root)

    def _update_settings_summary(self) -> None:
        api_status = "已配置" if all(
            [self.api_key.get().strip(), self.secret_key.get().strip(), self.passphrase.get().strip()]
        ) else "未配置"
        mail_status = "邮件已启用" if self.notify_enabled.get() else "邮件未启用"
        self.settings_summary_text.set(
            f"{api_status} | {mail_status} | {self.environment_label.get()} | {self.trade_mode_label.get()} | "
            f"{self.position_mode_label.get()}"
        )
        if hasattr(self, "launcher_status_summary_text"):
            self.launcher_status_summary_text.set(f"API：{api_status} | 通知：{mail_status}")
        if hasattr(self, "launcher_mode_summary_text"):
            self.launcher_mode_summary_text.set(
                f"{self.environment_label.get()} | {self.trade_mode_label.get()} | {self.position_mode_label.get()}"
            )

    def _append_logged_message(
        self,
        message: str,
        *,
        extra_log_path: Path | None = None,
        extra_log_owner: str = "",
    ) -> None:
        line = append_log_line(message)
        if extra_log_path is not None:
            try:
                append_preformatted_log_line(line, path=extra_log_path)
            except Exception as exc:
                failure_key = str(extra_log_path)
                if failure_key not in self._strategy_log_write_failures:
                    self._strategy_log_write_failures.add(failure_key)
                    owner_prefix = f"{extra_log_owner} " if extra_log_owner else ""
                    self._enqueue_log(f"{owner_prefix}独立日志写入失败：{exc}")
        self.log_queue.put(line)

    @staticmethod
    def _with_session_fill_time(message: str, *, observed_at: datetime) -> str:
        text = str(message or "").strip()
        if not text or "成交时间=" in text or "成交" not in text or "未成交" in text:
            return text
        return f"{text} | 成交时间={observed_at.strftime('%Y-%m-%d %H:%M:%S')}"

    def _log_session_message(self, session: StrategySession, message: str) -> None:
        message = self._with_session_fill_time(message, observed_at=datetime.now())
        self._record_session_runtime_message(session.session_id, message)
        self._append_logged_message(
            f"{session.log_prefix} {message}",
            extra_log_path=session.log_file_path,
            extra_log_owner=session.log_prefix,
        )

    def _make_session_logger(
        self,
        session_id: str,
        strategy_name: str,
        symbol: str,
        api_name: str = "",
        log_file_path: Path | None = None,
    ):
        prefix = f"[{api_name}] [{session_id} {strategy_name} {symbol}]" if api_name else f"[{session_id} {strategy_name} {symbol}]"

        def _logger(message: str) -> None:
            message = self._with_session_fill_time(message, observed_at=datetime.now())
            self._record_session_runtime_message(session_id, message)
            if self._parse_runtime_heartbeat_control_message(message) is not None:
                return
            self._append_logged_message(
                f"{prefix} {message}",
                extra_log_path=log_file_path,
                extra_log_owner=prefix,
            )

        return _logger

    def _make_system_logger(self, name: str):
        prefix = f"[{name}]"

        def _logger(message: str) -> None:
            self._enqueue_log(f"{prefix} {message}")

        return _logger

    def _create_session_engine(
        self,
        *,
        strategy_id: str,
        strategy_name: str,
        session_id: str,
        symbol: str,
        api_name: str,
        log_file_path: Path | None,
        notifier: EmailNotifier | None,
        direction_label: str,
        run_mode_label: str,
        trader_id: str = "",
    ) -> StrategyEngine:
        session_logger = self._make_session_logger(
            session_id,
            strategy_name,
            symbol,
            api_name,
            log_file_path,
        )
        return StrategyEngine(
            self.client,
            session_logger,
            market_data_hub=self.market_data_hub,
            notifier=notifier,
            strategy_name=strategy_name,
            session_id=session_id,
            direction_label=direction_label,
            run_mode_label=run_mode_label,
            trader_id=trader_id,
            api_name=api_name,
            trade_settlement_waiter=lambda stop_event: self._wait_for_session_trade_settlement(
                session_id,
                stop_event,
            ),
        )

    def _wait_for_session_trade_settlement(self, session_id: str, stop_event: threading.Event) -> bool:
        session = self.sessions.get(session_id)
        if session is None or session.active_trade is None:
            return True
        trade = session.active_trade
        key = (session_id, trade.round_id)
        events = getattr(self, "_session_trade_settlement_events", None)
        if not isinstance(events, dict):
            events = {}
            self._session_trade_settlement_events = events
        results = getattr(self, "_session_trade_settlement_results", None)
        if not isinstance(results, dict):
            results = {}
            self._session_trade_settlement_results = results
        event = threading.Event()
        events[key] = event
        results.pop(key, None)
        if not trade.reconciliation_started:
            trade.reconciliation_started = True
            self._start_session_trade_reconciliation(session, trade)
        try:
            while not stop_event.is_set():
                if event.wait(0.2):
                    return bool(results.pop(key, False))
            return False
        finally:
            if events.get(key) is event:
                events.pop(key, None)

    def _publish_session_trade_settlement_result(self, session_id: str, round_id: str, *, success: bool) -> None:
        key = (session_id, round_id)
        events = getattr(self, "_session_trade_settlement_events", None)
        if not isinstance(events, dict):
            return
        event = events.get(key)
        if event is None:
            return
        results = getattr(self, "_session_trade_settlement_results", None)
        if not isinstance(results, dict):
            results = {}
            self._session_trade_settlement_results = results
        results[key] = success
        event.set()

    def _next_session_id(self) -> str:
        while True:
            self._session_counter += 1
            session_id = f"S{self._session_counter:02d}"
            if session_id not in self.sessions:
                return session_id

    def _record_session_runtime_message(self, session_id: str, message: str) -> None:
        session = self.sessions.get(session_id)
        if session is None:
            return
        text = str(message or "").strip()
        if not text:
            return
        observed_at = datetime.now()
        heartbeat_label = self._parse_runtime_heartbeat_control_message(text)
        if heartbeat_label is not None:
            self._touch_session_runtime_heartbeat(session, heartbeat_label, observed_at=observed_at)
            pending_updates = getattr(self, "_pending_runtime_session_updates", None)
            if not isinstance(pending_updates, set):
                pending_updates = set()
                self._pending_runtime_session_updates = pending_updates
            pending_updates.add(session_id)
            return
        session.last_message = text
        session.last_message_at = observed_at
        inferred = _infer_session_runtime_status(text, session.runtime_status)
        if inferred:
            session.runtime_status = inferred
        visible_heartbeat_label = self._runtime_heartbeat_label_from_message(text)
        if visible_heartbeat_label is not None:
            self._touch_session_runtime_heartbeat(session, visible_heartbeat_label, observed_at=observed_at)
        self._track_session_trade_runtime(session, text)
        if QuantApp._runtime_message_requires_position_snapshot_refresh(text):
            request_position_refresh = getattr(self, "_request_session_position_snapshot_refresh", None)
            if callable(request_position_refresh):
                request_position_refresh(session)
        QuantApp._apply_semi_auto_runtime_message(self, session, text)
        pending_updates = getattr(self, "_pending_runtime_session_updates", None)
        if not isinstance(pending_updates, set):
            pending_updates = set()
            self._pending_runtime_session_updates = pending_updates
        pending_updates.add(session_id)

    def _drain_pending_runtime_session_updates(self) -> None:
        pending_updates = getattr(self, "_pending_runtime_session_updates", None)
        if not isinstance(pending_updates, set) or not pending_updates:
            return
        session_ids = list(pending_updates)
        pending_updates.clear()
        selected_session_id = getattr(self, "_selected_session_detail_session_id", None)
        selected_changed = False
        for session_id in session_ids:
            session = self.sessions.get(session_id)
            if session is None:
                continue
            self._upsert_session_row(session)
            if session_id == selected_session_id:
                selected_changed = True
        if selected_changed:
            self._refresh_selected_session_details()

    def _ensure_session_trade_runtime(
        self,
        session: StrategySession,
        *,
        observed_at: datetime,
        signal_bar_at: datetime | None = None,
    ) -> StrategyTradeRuntimeState:
        current = session.active_trade
        if current is None or current.reconciliation_started:
            current = StrategyTradeRuntimeState(
                round_id=f"{session.session_id}-{observed_at.strftime('%Y%m%d%H%M%S%f')}",
                signal_bar_at=signal_bar_at,
            )
            session.active_trade = current
            self._clear_session_manual_management_state(session)
        elif signal_bar_at is not None and current.signal_bar_at is None:
            current.signal_bar_at = signal_bar_at
        return current

    def _track_session_trade_runtime(self, session: StrategySession, message: str) -> None:
        observed_at = datetime.now()
        signal_bar_at = _extract_session_bar_time(message)
        if "挂单已提交到 OKX" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            entry_order_id = _extract_log_field(message, "ordId")
            if entry_order_id:
                trade.entry_order_id = entry_order_id
            return
        if "委托追踪" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            client_order_id = _extract_log_field(message, "clOrdId")
            if client_order_id:
                trade.entry_client_order_id = client_order_id
            return
        if "挂单已成交" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            trade.opened_logged_at = observed_at
            entry_order_id = _extract_log_field(message, "ordId")
            if entry_order_id:
                trade.entry_order_id = entry_order_id
            entry_price = _extract_log_field_decimal(message, "开仓价")
            if entry_price is not None:
                trade.entry_price = entry_price
            size = _extract_log_field_decimal(message, "数量")
            if size is not None:
                trade.size = size
            QuantApp._trader_desk_sync_open_trade_state(self, session)
            QuantApp._apply_semi_auto_task_opened(self, session)
            return
        if "交易员虚拟止损监控启动" in message:
            trade = session.active_trade
            if trade is None:
                return
            stop_price = _extract_log_field_decimal(message, "策略止损")
            if stop_price is not None:
                trade.current_stop_price = stop_price
            return
        if "交易员动态止盈保护价已上移" in message:
            trade = session.active_trade
            if trade is None:
                return
            new_stop = _extract_log_field_decimal(message, "新保护价") or _extract_log_field_decimal(message, "保护价")
            if new_stop is not None:
                trade.current_stop_price = new_stop
            return
        if "交易员虚拟止损已触发（不平仓）" in message:
            trade = session.active_trade
            if trade is None:
                return
            stop_price = _extract_log_field_decimal(message, "策略止损")
            if stop_price is not None:
                trade.current_stop_price = stop_price
            return
        if "初始 OKX 止损已提交" in message or "初始 OKX 止损已补挂" in message:
            trade = session.active_trade
            if trade is None:
                return
            algo_cl_ord_id = _extract_log_field(message, "algoClOrdId")
            if algo_cl_ord_id:
                trade.protective_algo_cl_ord_id = algo_cl_ord_id
            stop_price = _extract_log_field_decimal(message, "止损")
            if stop_price is not None:
                trade.current_stop_price = stop_price
            return
        if "OKX 动态止损已上移" in message:
            trade = session.active_trade
            if trade is None:
                return
            new_stop = _extract_log_field_decimal(message, "新止损") or _extract_log_field_decimal(message, "止损")
            if new_stop is not None:
                trade.current_stop_price = new_stop
            return
        if (
            "本轮持仓已结束，继续监控下一次信号" in message
            or "仓位关闭已确认" in message
        ):
            trade = session.active_trade
            if trade is None or trade.reconciliation_started:
                return
            trade.reconciliation_started = True
            QuantApp._mark_semi_auto_task_settling(self, session)
            self._start_session_trade_reconciliation(session, trade)

    @staticmethod
    def _semi_auto_task_for_session(self, session: StrategySession):
        task_id = str(getattr(session, "semi_auto_task_id", "") or "").strip()
        if not task_id:
            return None
        for task in getattr(self, "_semi_auto_desk_tasks", []):
            if str(getattr(task, "task_id", "") or "").strip() == task_id:
                return task
        return None

    @staticmethod
    def _semi_auto_task_direction(task) -> str:
        direction_label = str(getattr(task, "direction_label", "") or "").strip().lower()
        if "做多" in direction_label or "long" in direction_label:
            return "long"
        if "做空" in direction_label or "short" in direction_label:
            return "short"
        payload = getattr(task, "template_payload", None)
        if isinstance(payload, dict):
            config_snapshot = payload.get("config_snapshot")
            if isinstance(config_snapshot, dict):
                signal_mode = str(config_snapshot.get("signal_mode", "") or "").strip().lower()
                if signal_mode == "long_only":
                    return "long"
                if signal_mode == "short_only":
                    return "short"
        return ""

    @staticmethod
    def _semi_auto_net_position_conflict_task(tasks, task, *, position_mode: str):
        if str(position_mode or "").strip().lower() == "long_short":
            return None
        requested_direction = QuantApp._semi_auto_task_direction(task)
        if requested_direction not in {"long", "short"}:
            return None
        opposite_direction = {"long": "short", "short": "long"}[requested_direction]
        pool_id = str(getattr(task, "pool_id", "") or "").strip()
        symbol = str(getattr(task, "symbol", "") or "").strip().upper()
        for other in tasks:
            if other is task or str(getattr(other, "status", "") or "").strip() not in {"queued", "running", "opened", "settling"}:
                continue
            if str(getattr(other, "pool_id", "") or "").strip() != pool_id:
                continue
            if str(getattr(other, "symbol", "") or "").strip().upper() != symbol:
                continue
            if QuantApp._semi_auto_task_direction(other) == opposite_direction:
                return other
        return None

    @staticmethod
    def _normalize_interrupted_semi_auto_tasks(tasks, *, now: datetime) -> bool:
        changed = False
        for task in tasks:
            status = str(getattr(task, "status", "") or "").strip()
            if status == "running":
                task.status = "queued"
                task.session_id = ""
                task.ended_reason = "程序重启，需人工重新启动"
                task.updated_at = now
                changed = True
            elif status in {"opened", "settling"}:
                task.status = "failed"
                task.ended_reason = "程序重启，需人工核对实际仓位"
                task.ended_at = now
                task.updated_at = now
                changed = True
        return changed

    @staticmethod
    def _save_semi_auto_desk_if_available(self) -> None:
        saver = getattr(self, "_save_semi_auto_desk_snapshot", None)
        if callable(saver):
            saver()

    @staticmethod
    def _finish_semi_auto_task(
        self,
        task,
        *,
        status: str,
        reason: str,
    ) -> None:
        now = datetime.now()
        task.status = status
        task.ended_reason = reason
        task.ended_at = now
        task.updated_at = now
        QuantApp._save_semi_auto_desk_if_available(self)

    @staticmethod
    def _apply_semi_auto_runtime_message(self, session: StrategySession, message: str) -> None:
        task = QuantApp._semi_auto_task_for_session(self, session)
        if task is None or str(getattr(task, "mode", "") or "").strip() != "evaluate_once":
            return
        if str(getattr(task, "status", "") or "").strip() not in {"queued", "running"}:
            return
        if not any(token in str(message or "") for token in ("当前无法生成挂单", "当前无信号")):
            return
        QuantApp._finish_semi_auto_task(self, task, status="completed_no_signal", reason="本次无信号")
        requester = getattr(self, "_request_stop_strategy_session", None)
        if callable(requester):
            requester(
                session.session_id,
                ended_reason="半自动单次判断无信号",
                source_label="半自动操盘台",
                show_dialog=False,
            )

    @staticmethod
    def _apply_semi_auto_task_opened(self, session: StrategySession) -> None:
        task = QuantApp._semi_auto_task_for_session(self, session)
        if task is None:
            return
        terminal_statuses = {"completed_no_signal", "completed_closed", "blocked_conflict", "cancelled", "failed"}
        if str(getattr(task, "status", "") or "").strip() in terminal_statuses:
            return
        now = datetime.now()
        task.status = "opened"
        task.updated_at = now
        pool_id = str(getattr(task, "pool_id", "") or "").strip()
        symbol = str(getattr(task, "symbol", "") or "").strip().upper()
        direction = str(getattr(task, "direction_label", "") or "").strip()
        requester = getattr(self, "_request_stop_strategy_session", None)
        for other in getattr(self, "_semi_auto_desk_tasks", []):
            if other is task:
                continue
            if str(getattr(other, "pool_id", "") or "").strip() != pool_id:
                continue
            if str(getattr(other, "symbol", "") or "").strip().upper() != symbol:
                continue
            if str(getattr(other, "direction_label", "") or "").strip() != direction:
                continue
            if str(getattr(other, "status", "") or "").strip() not in {"queued", "running"}:
                continue
            QuantApp._finish_semi_auto_task(self, other, status="blocked_conflict", reason="仓位冲突未执行")
            other_session_id = str(getattr(other, "session_id", "") or "").strip()
            if other_session_id and callable(requester):
                requester(
                    other_session_id,
                    ended_reason="仓位冲突未执行",
                    source_label="半自动操盘台仓位冲突",
                    show_dialog=False,
                )
        QuantApp._save_semi_auto_desk_if_available(self)

    @staticmethod
    def _mark_semi_auto_task_settling(self, session: StrategySession) -> None:
        task = QuantApp._semi_auto_task_for_session(self, session)
        if task is None or str(getattr(task, "status", "") or "").strip() != "opened":
            return
        task.status = "settling"
        task.updated_at = datetime.now()
        QuantApp._save_semi_auto_desk_if_available(self)

    @staticmethod
    def _apply_semi_auto_task_settlement(
        self,
        session: StrategySession,
        ledger_record: StrategyTradeLedgerRecord,
    ) -> None:
        task = QuantApp._semi_auto_task_for_session(self, session)
        if task is None:
            return
        ledger_task_id = str(getattr(ledger_record, "semi_auto_task_id", "") or "").strip()
        if ledger_task_id and ledger_task_id != str(getattr(task, "task_id", "") or "").strip():
            return
        task.ledger_record_id = str(getattr(ledger_record, "record_id", "") or "").strip()
        close_reason = str(getattr(ledger_record, "close_reason", "") or "").strip() or "本次交易已结算"
        QuantApp._finish_semi_auto_task(self, task, status="completed_closed", reason=close_reason)
        requester = getattr(self, "_request_stop_strategy_session", None)
        if callable(requester):
            requester(
                session.session_id,
                ended_reason="半自动本次交易已结算",
                source_label="半自动操盘台",
                show_dialog=False,
            )

    def _trader_desk_sync_open_trade_state(self, session: StrategySession) -> None:
        trader_id = getattr(session, "trader_id", "").strip()
        trader_slot_id = getattr(session, "trader_slot_id", "").strip()
        if not trader_id or not trader_slot_id:
            return
        slot = self._trader_desk_slot_for_session(session.session_id, trader_slot_id)
        trade = session.active_trade
        if slot is None or trade is None or trade.opened_logged_at is None:
            return
        changed = False
        if slot.status == "watching":
            slot.status = "open"
            slot.quota_occupied = True
            slot.opened_at = trade.opened_logged_at or datetime.now()
            changed = True
        if slot.entry_price is None and trade.entry_price is not None:
            slot.entry_price = trade.entry_price
            changed = True
        if slot.size is None and trade.size is not None:
            slot.size = trade.size
            changed = True
        if not changed:
            return
        run = self._trader_desk_run_by_id(trader_id, create=True)
        if run is not None and run.armed_session_id == session.session_id:
            run.armed_session_id = ""
            lock_signal = QuantApp._trader_wave_lock_signal_from_session(session)
            if lock_signal:
                run.wave_lock_signal = lock_signal
            run.last_event_at = datetime.now()
            run.updated_at = datetime.now()
        self._trader_desk_add_event(
            trader_id,
            f"额度格已开仓 | 会话={session.session_id} | 开仓价={_format_optional_decimal(slot.entry_price)} | 数量={_format_optional_decimal(slot.size)}",
        )
        self._save_trader_desk_snapshot()
        self._ensure_trader_watcher(trader_id)

    def _start_session_trade_reconciliation(
        self,
        session: StrategySession,
        trade: StrategyTradeRuntimeState,
    ) -> None:
        credentials = self._credentials_for_profile_or_none(session.api_name)
        if credentials is None:
            self._log_session_message(
                session,
                "检测到仓位已关闭，但未找到该会话对应的 API 凭证，无法自动归因与结算。",
            )
            if session.active_trade is not None and session.active_trade.round_id == trade.round_id:
                session.active_trade.reconciliation_started = False
            self._publish_session_trade_settlement_result(session.session_id, trade.round_id, success=False)
            return
        self._log_session_message(
            session,
            f"检测到仓位已关闭，开始归因 | 最近保护单={trade.protective_algo_cl_ord_id or '-'}",
        )
        trade_snapshot = StrategyTradeRuntimeState(
            round_id=trade.round_id,
            signal_bar_at=trade.signal_bar_at,
            opened_logged_at=trade.opened_logged_at,
            entry_order_id=trade.entry_order_id,
            entry_client_order_id=trade.entry_client_order_id,
            entry_price=trade.entry_price,
            size=trade.size,
            protective_algo_id=trade.protective_algo_id,
            protective_algo_cl_ord_id=trade.protective_algo_cl_ord_id,
            current_stop_price=trade.current_stop_price,
            reconciliation_started=True,
        )
        threading.Thread(
            target=self._reconcile_session_trade_worker,
            args=(session.session_id, trade_snapshot, credentials),
            daemon=True,
        ).start()

    def _load_strategy_trade_reconciliation_snapshot(
        self,
        session: StrategySession,
        credentials: Credentials,
        environment: str,
    ) -> StrategyTradeReconciliationSnapshot:
        trade_inst_id = (session.config.trade_inst_id or session.config.inst_id or session.symbol).strip().upper()
        inst_type = infer_inst_type(trade_inst_id) if trade_inst_id else "SWAP"
        inst_types = (inst_type,)
        snapshot = StrategyTradeReconciliationSnapshot(
            effective_environment=environment,
            order_history=self.client.get_order_history(credentials, environment=environment, inst_types=inst_types, limit=400),
            fills=self.client.get_fills_history(credentials, environment=environment, inst_types=inst_types, limit=400),
            position_history=self.client.get_positions_history(
                credentials,
                environment=environment,
                inst_types=inst_types if inst_type != "SPOT" else ("SPOT",),
                limit=200,
            ),
            account_bills=self.client.get_account_bills_history(
                credentials,
                environment=environment,
                inst_types=inst_types,
                limit=300,
            ),
        )
        position_instruments = dict(getattr(self, "_position_instruments", {}) or {})
        if trade_inst_id and trade_inst_id not in position_instruments:
            position_instruments.update(_safe_build_history_instrument_map(self.client, [trade_inst_id]))
        snapshot.position_instruments = position_instruments
        return snapshot

    def _load_strategy_trade_reconciliation_snapshot_with_fallback(
        self,
        session: StrategySession,
        credentials: Credentials,
    ) -> StrategyTradeReconciliationSnapshot:
        environment = session.config.environment
        try:
            return self._load_strategy_trade_reconciliation_snapshot(session, credentials, environment)
        except Exception as exc:
            message = str(exc)
            if "50101" not in message or "current environment" not in message:
                raise
            alternate = "live" if environment == "demo" else "demo"
            snapshot = self._load_strategy_trade_reconciliation_snapshot(session, credentials, alternate)
            snapshot.environment_note = f"本轮归因自动切换到 {'实盘' if alternate == 'live' else '模拟'} 环境读取。"
            return snapshot

    @staticmethod
    def _is_funding_fee_bill(item: OkxAccountBillItem) -> bool:
        if (item.bill_sub_type or "").strip() in FUNDING_FEE_BILL_SUBTYPES:
            return True
        text = " ".join(
            value.strip().lower()
            for value in (item.bill_type or "", item.bill_sub_type or "", item.business_type or "", item.event_type or "")
            if value
        )
        return any(marker in text for marker in FUNDING_FEE_BILL_MARKERS)

    @staticmethod
    def _strategy_trade_direction_sign(session: StrategySession) -> int | None:
        direction = UiStrategySessionsMixin._trader_wave_lock_signal_from_session(session)
        if direction == "long":
            return 1
        if direction == "short":
            return -1
        return None

    @staticmethod
    def _strategy_trade_expected_pos_side(session: StrategySession) -> str:
        position_mode = str(getattr(getattr(session, "config", None), "position_mode", "") or "").strip().lower()
        if position_mode != "long_short":
            return ""
        direction = UiStrategySessionsMixin._trader_wave_lock_signal_from_session(session)
        if direction in {"long", "short"}:
            return direction
        return ""

    @staticmethod
    def _strategy_trade_local_close_reason_hint(message: str) -> str:
        text = str(message or "").strip()
        if not text:
            return ""
        if "本地斜率转正平仓已成交" in text:
            return "斜率转正平仓"
        if "本地止损平仓已成交" in text:
            return "本地止损触发"
        if "本地止盈平仓已成交" in text:
            return "本地止盈触发"
        if "平仓已成交" in text:
            return "本地主动平仓"
        return ""

    @staticmethod
    def _match_strategy_trade_position_history(
        items: list[OkxPositionHistoryItem],
        *,
        inst_id: str,
        pos_side: str,
        entry_price: Decimal | None,
        exit_price: Decimal | None,
        size: Decimal | None,
        open_ms: int,
        close_ms: int,
    ) -> OkxPositionHistoryItem | None:
        normalized_inst_id = str(inst_id or "").strip().upper()
        expected_pos_side = str(pos_side or "").strip().lower()
        expected_size = abs(size) if size is not None else Decimal("0")
        expected_entry = entry_price if entry_price is not None and entry_price > 0 else None
        expected_exit = exit_price if exit_price is not None and exit_price > 0 else None
        best_item: OkxPositionHistoryItem | None = None
        best_score = -1
        best_time_gap: int | None = None
        for item in items:
            item_inst_id = str(getattr(item, "inst_id", "") or "").strip().upper()
            if normalized_inst_id and item_inst_id != normalized_inst_id:
                continue
            update_time = getattr(item, "update_time", None) or 0
            if open_ms > 0 and update_time and update_time < open_ms:
                continue

            score = 100
            item_pos_side = str(getattr(item, "pos_side", "") or "").strip().lower()
            if expected_pos_side and item_pos_side:
                if item_pos_side != expected_pos_side:
                    continue
                score += 40

            close_size_value = getattr(item, "close_size", None)
            if close_size_value is not None and expected_size > 0:
                close_size = abs(close_size_value)
                diff_ratio = abs(close_size - expected_size) / expected_size
                if diff_ratio <= Decimal("0.02"):
                    score += 45
                elif diff_ratio <= Decimal("0.10"):
                    score += 25
                elif close_size < expected_size * Decimal("0.5"):
                    continue

            open_avg_price = getattr(item, "open_avg_price", None)
            if open_avg_price is not None and expected_entry is not None:
                diff_ratio = abs(open_avg_price - expected_entry) / expected_entry
                if diff_ratio <= Decimal("0.002"):
                    score += 35
                elif diff_ratio <= Decimal("0.02"):
                    score += 20
                elif diff_ratio > Decimal("0.08"):
                    score -= 20

            close_avg_price = getattr(item, "close_avg_price", None)
            if close_avg_price is not None and expected_exit is not None:
                diff_ratio = abs(close_avg_price - expected_exit) / expected_exit
                if diff_ratio <= Decimal("0.002"):
                    score += 35
                elif diff_ratio <= Decimal("0.02"):
                    score += 20
                elif diff_ratio > Decimal("0.08"):
                    score -= 20

            if update_time > 0:
                time_gap = abs(update_time - close_ms) if close_ms > 0 else 0
                if close_ms > 0:
                    if time_gap <= 2 * 60 * 1000:
                        score += 25
                    elif time_gap <= 15 * 60 * 1000:
                        score += 15
                    elif time_gap <= 2 * 60 * 60 * 1000:
                        score += 5
                    else:
                        score -= 10
                else:
                    time_gap = 0
            else:
                time_gap = None

            if getattr(item, "realized_pnl", None) is not None or getattr(item, "pnl", None) is not None:
                score += 5

            if score > best_score:
                best_item = item
                best_score = score
                best_time_gap = time_gap
                continue
            if score == best_score and score >= 100:
                current_gap = time_gap if time_gap is not None else 1 << 30
                chosen_gap = best_time_gap if best_time_gap is not None else 1 << 30
                if current_gap < chosen_gap:
                    best_item = item
                    best_time_gap = time_gap
                elif current_gap == chosen_gap and update_time > (best_item.update_time or 0):
                    best_item = item
                    best_time_gap = time_gap
        return best_item if best_score >= 100 else None

    def _estimate_strategy_trade_gross_pnl(
        self,
        session: StrategySession,
        snapshot: StrategyTradeReconciliationSnapshot,
        *,
        trade_inst_id: str,
        entry_price: Decimal | None,
        exit_price: Decimal | None,
        size: Decimal | None,
    ) -> Decimal | None:
        if not trade_inst_id or entry_price is None or exit_price is None or size is None or size <= 0:
            return None
        direction_sign = UiStrategySessionsMixin._strategy_trade_direction_sign(session)
        if direction_sign is None:
            return None
        instruments = dict(getattr(snapshot, "position_instruments", {}) or {})
        if not instruments:
            instruments = dict(getattr(self, "_position_instruments", {}) or {})
        base_currency = _extract_asset_key(trade_inst_id).upper()
        quote_currency = (_extract_quote_key(trade_inst_id) or "").upper()
        amount, currency = _history_display_amount(
            inst_id=trade_inst_id,
            inst_type=infer_inst_type(trade_inst_id) if trade_inst_id else "SWAP",
            size=size,
            reference_price=entry_price,
            instruments=instruments,
        )
        if amount is None or amount <= 0:
            return None
        if quote_currency not in {"USDT", "USD", "USDC"} or currency != base_currency:
            return None
        return (exit_price - entry_price) * amount * direction_sign

    @staticmethod
    def _strategy_trade_reconciliation_needs_retry(result: StrategyTradeReconciliationResult) -> bool:
        if result.error_message != "" or result.ledger_record is None:
            return False
        record = result.ledger_record
        if record.net_pnl is None or record.gross_pnl is None:
            return True
        return record.exit_fee is None

    def _build_strategy_trade_reconciliation_result(
        self,
        session: StrategySession,
        trade: StrategyTradeRuntimeState,
        snapshot: StrategyTradeReconciliationSnapshot,
    ) -> StrategyTradeReconciliationResult:
        trade_inst_id = (session.config.trade_inst_id or session.config.inst_id or session.symbol).strip().upper()
        open_anchor = trade.opened_logged_at or datetime.now()
        open_ms = int((open_anchor - timedelta(minutes=2)).timestamp() * 1000)
        close_ms_hint = int(trade.closed_logged_at.timestamp() * 1000) if trade.closed_logged_at is not None else 0

        # A manual flatten is intentionally submitted without the session's
        # client-order-id.  Its exact order id was captured at submission, so
        # include that one order even though it does not carry a strategy tag.
        # The instrument check prevents a same-id/mismatched record from being
        # used in a multi-symbol API account.
        exact_exit_order_id = str(trade.exit_order_id or "").strip()
        session_orders = [
            item
            for item in snapshot.order_history
            if (
                _trade_order_belongs_to_session(item, session)
                or (exact_exit_order_id and (item.order_id or "").strip() == exact_exit_order_id)
            )
            and (not trade_inst_id or item.inst_id.strip().upper() == trade_inst_id)
        ]
        recent_orders = [item for item in session_orders if _trade_order_event_time(item) >= open_ms]
        if not recent_orders:
            recent_orders = session_orders

        entry_order = next(
            (
                item
                for item in recent_orders
                if trade.entry_order_id and (item.order_id or "").strip() == trade.entry_order_id
            ),
            None,
        )
        if entry_order is None:
            entry_order = next(
                (
                    item
                    for item in recent_orders
                    if trade.entry_client_order_id and (item.client_order_id or "").strip() == trade.entry_client_order_id
                ),
                None,
            )
        if entry_order is None:
            entry_candidates = [item for item in recent_orders if _trade_order_session_role(item, session) == "ent"]
            entry_candidates.sort(key=_trade_order_event_time)
            entry_order = next(
                (
                    item
                    for item in entry_candidates
                    if (item.filled_size or Decimal("0")) > 0 or (item.state or "").strip().lower() == "filled"
                ),
                entry_candidates[0] if entry_candidates else None,
            )

        protective_orders = [item for item in recent_orders if _trade_order_session_role(item, session) == "slg"]
        protective_orders.sort(
            key=lambda item: (
                0
                if trade.protective_algo_cl_ord_id
                and (item.algo_client_order_id or "").strip() == trade.protective_algo_cl_ord_id
                else 1,
                -_trade_order_event_time(item),
            )
        )
        protective_order = protective_orders[0] if protective_orders else None

        exit_orders = [item for item in recent_orders if _trade_order_session_role(item, session) == "exi"]
        exit_orders.sort(key=_trade_order_event_time, reverse=True)
        direct_exit_order = next(
            (
                item
                for item in recent_orders
                if trade.exit_order_id and (item.order_id or "").strip() == trade.exit_order_id
            ),
            None,
        )
        filled_exit_order = next(
            (
                item
                for item in exit_orders
                if (item.filled_size or Decimal("0")) > 0
                or (item.actual_size or Decimal("0")) > 0
                or (item.state or "").strip().lower() == "filled"
            ),
            None,
        )

        relevant_fills = [
            item
            for item in snapshot.fills
            if (not trade_inst_id or item.inst_id.strip().upper() == trade_inst_id)
            and (item.fill_time or 0) >= open_ms
        ]
        entry_order_ids = {
            value
            for value in (
                trade.entry_order_id,
                entry_order.order_id if entry_order is not None else "",
            )
            if value
        }
        close_order_ids = {
            value
            for value in (
                trade.exit_order_id,
                direct_exit_order.order_id if direct_exit_order is not None else "",
                filled_exit_order.order_id if filled_exit_order is not None else "",
                protective_order.order_id if protective_order is not None else "",
            )
            if value
        }
        entry_fills = [item for item in relevant_fills if (item.order_id or "") in entry_order_ids]
        close_fills = [item for item in relevant_fills if (item.order_id or "") in close_order_ids]

        relevant_position_history = [
            item
            for item in snapshot.position_history
            if (not trade_inst_id or item.inst_id.strip().upper() == trade_inst_id)
            and (item.update_time or 0) >= open_ms
        ]
        effective_entry_price = (
            _weighted_average_fill_price(entry_fills)
            or trade.entry_price
            or (entry_order.avg_price if entry_order is not None else None)
            or (entry_order.actual_price if entry_order is not None else None)
            or (entry_order.price if entry_order is not None else None)
        )
        effective_size = (
            trade.exit_size
            or _sum_fill_size(close_fills)
            or _sum_fill_size(entry_fills)
            or trade.size
            or (entry_order.filled_size if entry_order is not None else None)
            or (entry_order.actual_size if entry_order is not None else None)
            or (entry_order.size if entry_order is not None else None)
        )
        effective_close_ms = max(
            [item.fill_time or 0 for item in close_fills]
            + [
                close_ms_hint,
                _trade_order_event_time(direct_exit_order) if direct_exit_order is not None else 0,
                _trade_order_event_time(filled_exit_order) if filled_exit_order is not None else 0,
                _trade_order_event_time(protective_order) if protective_order is not None else 0,
            ]
        )
        effective_exit_price = (
            _weighted_average_fill_price(close_fills)
            or (direct_exit_order.actual_price if direct_exit_order is not None else None)
            or (direct_exit_order.avg_price if direct_exit_order is not None else None)
            or (direct_exit_order.price if direct_exit_order is not None else None)
            or trade.exit_price
            or (filled_exit_order.actual_price if filled_exit_order is not None else None)
            or (filled_exit_order.avg_price if filled_exit_order is not None else None)
            or (filled_exit_order.price if filled_exit_order is not None else None)
            or (protective_order.actual_price if protective_order is not None else None)
            or (protective_order.avg_price if protective_order is not None else None)
            or (protective_order.price if protective_order is not None else None)
            or trade.current_stop_price
        )
        matched_position_history = UiStrategySessionsMixin._match_strategy_trade_position_history(
            relevant_position_history,
            inst_id=trade_inst_id,
            pos_side=UiStrategySessionsMixin._strategy_trade_expected_pos_side(session),
            entry_price=effective_entry_price,
            exit_price=effective_exit_price,
            size=effective_size,
            open_ms=open_ms,
            close_ms=effective_close_ms,
        )

        close_reason = "持仓已关闭（原因待确认）"
        reason_confidence = "low"
        close_order = filled_exit_order
        protective_executed = False
        if protective_order is not None:
            protective_executed = (
                (protective_order.actual_size or Decimal("0")) > 0
                or (protective_order.filled_size or Decimal("0")) > 0
                or protective_order.actual_price is not None
                or (
                    protective_order.order_id is not None
                    and any((item.order_id or "") == protective_order.order_id for item in close_fills)
                )
        )
        if protective_executed:
            close_reason = "OKX止损触发"
            reason_confidence = "high"
            close_order = protective_order
        elif trade.manual_reason == "manual_flatten" or trade.close_reason_hint == "人工提前平仓":
            close_reason = "人工提前平仓"
            reason_confidence = "high" if direct_exit_order is not None or close_fills else "medium"
            close_order = direct_exit_order or filled_exit_order
        elif trade.close_reason_hint:
            close_reason = trade.close_reason_hint
            reason_confidence = "high" if trade.exit_order_id or trade.exit_price is not None else "medium"
            close_order = direct_exit_order or filled_exit_order
        elif direct_exit_order is not None:
            close_reason = "策略主动平仓"
            reason_confidence = "high"
            close_order = direct_exit_order
        elif filled_exit_order is not None:
            close_reason = "策略主动平仓"
            reason_confidence = "high"
        elif close_fills:
            close_reason = "外部成交平仓"
            reason_confidence = "medium"
        elif matched_position_history is not None:
            close_reason = "持仓已关闭（原因待确认）"
            reason_confidence = "medium"

        entry_price = (
            effective_entry_price
        )
        size = (
            effective_size
        )
        exit_price = (
            _weighted_average_fill_price(close_fills)
            or (close_order.actual_price if close_order is not None else None)
            or (close_order.avg_price if close_order is not None else None)
            or (close_order.price if close_order is not None else None)
            or trade.exit_price
            or (matched_position_history.close_avg_price if matched_position_history is not None else None)
            or trade.current_stop_price
        )
        entry_fee = _sum_fill_fee(entry_fills)
        if entry_fee is None and entry_order is not None:
            entry_fee = entry_order.fee
        exit_fee = _sum_fill_fee(close_fills)
        if exit_fee is None and close_order is not None:
            exit_fee = close_order.fee
        if exit_fee is None and matched_position_history is not None:
            exit_fee = getattr(matched_position_history, "fee", None)
        gross_pnl = _sum_fill_pnl(close_fills)
        if gross_pnl is None and close_order is not None:
            gross_pnl = close_order.pnl
        if gross_pnl is None and matched_position_history is not None:
            gross_pnl = matched_position_history.pnl

        close_time_ms = max(
            [item.fill_time or 0 for item in close_fills]
            + [
                close_ms_hint,
                _trade_order_event_time(close_order) if close_order is not None else 0,
                matched_position_history.update_time if matched_position_history is not None else 0,
            ]
        )
        if close_time_ms > 0:
            closed_at = datetime.fromtimestamp(close_time_ms / 1000)
        else:
            closed_at = datetime.now()

        funding_fee = None
        if snapshot.account_bills:
            funding_total = Decimal("0")
            funding_seen = False
            close_window_ms = int((closed_at + timedelta(minutes=2)).timestamp() * 1000)
            for bill in snapshot.account_bills:
                if trade_inst_id and bill.inst_id.strip().upper() != trade_inst_id:
                    continue
                if (bill.bill_time or 0) < open_ms or (bill.bill_time or 0) > close_window_ms:
                    continue
                if not self._is_funding_fee_bill(bill):
                    continue
                amount = bill.amount
                if amount is None:
                    amount = bill.pnl if bill.pnl is not None else bill.balance_change
                if amount is None:
                    continue
                funding_total += amount
                funding_seen = True
            if funding_seen:
                funding_fee = funding_total
        if funding_fee is None and matched_position_history is not None:
            funding_fee = getattr(matched_position_history, "funding_fee", None)

        if (
            gross_pnl is None
            and matched_position_history is not None
            and matched_position_history.realized_pnl is not None
            and (entry_fee is not None or exit_fee is not None or funding_fee is not None)
        ):
            gross_pnl = (
                matched_position_history.realized_pnl
                - (entry_fee or Decimal("0"))
                - (exit_fee or Decimal("0"))
                - (funding_fee or Decimal("0"))
            )
        if gross_pnl is None:
            gross_pnl = self._estimate_strategy_trade_gross_pnl(
                session,
                snapshot,
                trade_inst_id=trade_inst_id,
                entry_price=entry_price,
                exit_price=exit_price,
                size=size,
            )

        net_pnl = None
        if matched_position_history is not None and matched_position_history.realized_pnl is not None:
            net_pnl = matched_position_history.realized_pnl
        elif gross_pnl is not None:
            net_pnl = gross_pnl + (entry_fee or Decimal("0")) + (exit_fee or Decimal("0")) + (funding_fee or Decimal("0"))
        if gross_pnl is None and net_pnl is not None and (entry_fee is not None or exit_fee is not None or funding_fee is not None):
            gross_pnl = net_pnl - (entry_fee or Decimal("0")) - (exit_fee or Decimal("0")) - (funding_fee or Decimal("0"))

        stop_assessment = None
        if "止损" in close_reason and entry_price is not None and exit_price is not None and size is not None:
            instruments = dict(getattr(snapshot, "position_instruments", {}) or {})
            if not instruments:
                instruments = dict(getattr(self, "_position_instruments", {}) or {})
            amount, currency = _history_display_amount(
                inst_id=trade_inst_id,
                inst_type=infer_inst_type(trade_inst_id),
                size=size,
                reference_price=entry_price,
                instruments=instruments,
            )
            base_currency = _extract_asset_key(trade_inst_id).upper()
            direction_sign = UiStrategySessionsMixin._strategy_trade_direction_sign(session)
            effective_stop = trade.current_stop_price or trade.initial_stop_price
            if amount is not None and amount > 0 and currency == base_currency and direction_sign and trade.initial_stop_price and effective_stop:
                stop_assessment = assess_stop_execution(
                    direction="long" if direction_sign > 0 else "short",
                    entry_price=entry_price,
                    initial_stop_price=trade.initial_stop_price,
                    effective_stop_price=effective_stop,
                    actual_exit_price=exit_price,
                    size=size,
                    price_delta_multiplier=amount / abs(size),
                    actual_price_loss_usdt=gross_pnl,
                )
        if stop_assessment is not None:
            trade.stop_execution_status = stop_assessment.status
            trade.planned_risk_usdt = stop_assessment.planned_risk_usdt
            trade.actual_price_loss_usdt = stop_assessment.actual_price_loss_usdt
            trade.effective_stop_price_at_exit = stop_assessment.effective_stop_price
            trade.stop_slippage_price = stop_assessment.stop_slippage_price
            trade.stop_slippage_usdt = stop_assessment.stop_slippage_usdt
            trade.stop_overrun_usdt = stop_assessment.stop_overrun_usdt
            trade.stop_overrun_pct = stop_assessment.stop_overrun_pct

        ledger_record = StrategyTradeLedgerRecord(
            record_id=self._next_strategy_trade_ledger_record_id(session, trade.round_id, closed_at),
            history_record_id=session.history_record_id or "",
            session_id=session.session_id,
            api_name=session.api_name,
            strategy_id=session.strategy_id,
            strategy_name=session.strategy_name,
            strategy_group_id=str(getattr(session, "strategy_group_id", "") or ""),
            symbol=trade_inst_id or session.symbol,
            direction_label=session.direction_label,
            run_mode_label=session.run_mode_label,
            environment=snapshot.effective_environment,
            signal_bar_at=trade.signal_bar_at,
            opened_at=trade.opened_logged_at,
            closed_at=closed_at,
            round_id=trade.round_id,
            entry_order_id=trade.entry_order_id or (entry_order.order_id if entry_order is not None else ""),
            entry_client_order_id=trade.entry_client_order_id,
            exit_order_id=(
                trade.exit_order_id
                or (close_order.order_id if close_order is not None and close_order.order_id is not None else "")
            ),
            protective_algo_id=protective_order.algo_id if protective_order is not None and protective_order.algo_id is not None else "",
            protective_algo_cl_ord_id=trade.protective_algo_cl_ord_id or (
                protective_order.algo_client_order_id if protective_order is not None else ""
            ),
            entry_price=entry_price,
            exit_price=exit_price,
            size=size,
            entry_fee=entry_fee,
            exit_fee=exit_fee,
            funding_fee=funding_fee,
            gross_pnl=gross_pnl,
            net_pnl=net_pnl,
            close_reason=close_reason,
            reason_confidence=reason_confidence,
            summary_note=snapshot.environment_note or "",
            planned_initial_risk_usdt=stop_assessment.planned_risk_usdt if stop_assessment is not None else None,
            actual_price_loss_usdt=stop_assessment.actual_price_loss_usdt if stop_assessment is not None else None,
            effective_stop_price_at_exit=stop_assessment.effective_stop_price if stop_assessment is not None else None,
            stop_slippage_price=stop_assessment.stop_slippage_price if stop_assessment is not None else None,
            stop_slippage_usdt=stop_assessment.stop_slippage_usdt if stop_assessment is not None else None,
            stop_overrun_usdt=stop_assessment.stop_overrun_usdt if stop_assessment is not None else None,
            stop_overrun_pct=stop_assessment.stop_overrun_pct if stop_assessment is not None else None,
            stop_execution_status=stop_assessment.status if stop_assessment is not None else "",
            updated_at=datetime.now(),
            semi_auto_pool_id=str(getattr(session, "semi_auto_pool_id", "") or "").strip(),
            semi_auto_task_id=str(getattr(session, "semi_auto_task_id", "") or "").strip(),
        )

        projected_trade_count = session.trade_count + 1
        projected_win_count = session.win_count + (1 if (net_pnl or Decimal("0")) > 0 else 0)
        projected_net_pnl = session.net_pnl_total + (net_pnl or Decimal("0"))
        win_rate_text = (
            _format_ratio(Decimal(projected_win_count) / Decimal(projected_trade_count), places=2)
            if projected_trade_count
            else "-"
        )
        attribution_summary = (
            "本轮结束"
            f" | roundId={trade.round_id or '-'}"
            f" | 原开仓ordId={trade.entry_order_id or '-'}"
            f" | clOrdId={trade.entry_client_order_id or '-'}"
            f" | 原因={close_reason} | 开仓均价={_format_optional_decimal(entry_price)} | "
            f"平仓均价={_format_optional_decimal(exit_price)} | 数量={_format_optional_decimal(size)} | "
            f"开仓手续费={_format_optional_usdt_precise(entry_fee, places=2)} | "
            f"平仓手续费={_format_optional_usdt_precise(exit_fee, places=2)} | "
            f"资金费={_format_optional_usdt_precise(funding_fee, places=2)} | "
            f"毛盈亏={_format_optional_usdt_precise(gross_pnl, places=2)} | "
            f"净盈亏={_format_optional_usdt_precise(net_pnl, places=2)}"
        )
        cumulative_summary = (
            f"会话累计 | 交易次数={projected_trade_count} | 胜率={win_rate_text} | "
            f"累计净盈亏={_format_optional_usdt_precise(projected_net_pnl, places=2)}"
        )
        return StrategyTradeReconciliationResult(
            session_id=session.session_id,
            round_id=trade.round_id,
            ledger_record=ledger_record,
            environment_note=snapshot.environment_note,
            attribution_summary=attribution_summary,
            cumulative_summary=cumulative_summary,
        )

    def _reconcile_session_trade_worker(
        self,
        session_id: str,
        trade: StrategyTradeRuntimeState,
        credentials: Credentials,
    ) -> None:
        session = self.sessions.get(session_id)
        if session is None:
            return
        result: StrategyTradeReconciliationResult | None = None
        manual_close_direct_query_attempted = False
        for attempt in range(3):
            try:
                snapshot = self._load_strategy_trade_reconciliation_snapshot_with_fallback(session, credentials)
                if not manual_close_direct_query_attempted:
                    manual_close_direct_query_attempted = self._append_confirmed_manual_close_to_reconciliation_snapshot(
                        session,
                        trade,
                        credentials,
                        snapshot,
                    )
                candidate = self._build_strategy_trade_reconciliation_result(session, trade, snapshot)
            except Exception as exc:
                if attempt >= 2:
                    result = StrategyTradeReconciliationResult(
                        session_id=session_id,
                        round_id=trade.round_id,
                        error_message=_format_network_error_message(str(exc)),
                    )
                    break
                time.sleep(1.2)
                continue
            result = candidate
            if not UiStrategySessionsMixin._strategy_trade_reconciliation_needs_retry(candidate) or attempt >= 2:
                break
            time.sleep(1.2)
        if result is None:
            result = StrategyTradeReconciliationResult(
                session_id=session_id,
                round_id=trade.round_id,
                error_message="本轮归因失败：未获取到有效结果。",
            )
        self.root.after(0, lambda: self._apply_strategy_trade_reconciliation_result(result))

    def _append_confirmed_manual_close_to_reconciliation_snapshot(
        self,
        session: StrategySession,
        trade: StrategyTradeRuntimeState,
        credentials: Credentials,
        snapshot: StrategyTradeReconciliationSnapshot,
    ) -> bool:
        """Recover an old manual close missing from bounded history lists.

        The normal reconciliation snapshot already requests recent orders and
        fills.  A historical manual market order may fall outside that bounded
        list, however.  Its logged ``ordId`` is an exact and safe key, so make
        one direct request only in that narrow recovery case; never treat a
        submission as settled unless OKX reports it filled.
        """
        if str(trade.manual_reason or "").strip().lower() != "manual_flatten" and trade.close_reason_hint != "人工提前平仓":
            return False
        exit_order_id = str(trade.exit_order_id or "").strip()
        trade_inst_id = (session.config.trade_inst_id or session.config.inst_id or session.symbol).strip().upper()
        if not exit_order_id or not trade_inst_id:
            return False
        if any((item.order_id or "").strip() == exit_order_id for item in snapshot.order_history):
            return False

        effective_config = replace(session.config, environment=snapshot.effective_environment)
        try:
            status = self.client.get_order(
                credentials,
                effective_config,
                inst_id=trade_inst_id,
                ord_id=exit_order_id,
            )
        except Exception as exc:
            # Do not discard usable fills/position history merely because this
            # optional old-order lookup is unavailable.
            note = f"人工平仓结算：ordId 定向查询失败，继续使用已有历史数据（{_format_network_error_message(str(exc))}）。"
            snapshot.environment_note = f"{snapshot.environment_note} {note}".strip()
            return True
        filled_size = status.filled_size or Decimal("0")
        state = str(status.state or "").strip().lower()
        if state != "filled" and filled_size <= 0:
            return True

        raw = status.raw if isinstance(status.raw, dict) else {}

        def _raw_decimal(*keys: str) -> Decimal | None:
            for key in keys:
                value = raw.get(key)
                if value in {None, ""}:
                    continue
                try:
                    return Decimal(str(value))
                except (InvalidOperation, ValueError):
                    continue
            return None

        def _raw_timestamp(*keys: str) -> int | None:
            for key in keys:
                value = raw.get(key)
                try:
                    parsed = int(str(value))
                except (TypeError, ValueError):
                    continue
                if parsed > 0:
                    return parsed
            return None

        confirmed_order = type(
            "ManualCloseOrder",
            (),
            {
                "client_order_id": str(raw.get("clOrdId") or ""),
                "algo_client_order_id": str(raw.get("algoClOrdId") or ""),
                "order_id": str(status.ord_id or exit_order_id),
                "algo_id": str(raw.get("algoId") or ""),
                "inst_id": trade_inst_id,
                "side": status.side,
                "pos_side": str(raw.get("posSide") or ""),
                "filled_size": status.filled_size,
                "actual_size": status.filled_size,
                "avg_price": status.avg_price,
                "actual_price": status.avg_price or status.price,
                "price": status.price,
                "fee": _raw_decimal("fee", "fillFee"),
                "pnl": _raw_decimal("pnl", "fillPnl"),
                "state": status.state,
                "update_time": _raw_timestamp("uTime", "fillTime", "cTime"),
                "created_time": _raw_timestamp("cTime", "uTime"),
            },
        )()
        snapshot.order_history.append(confirmed_order)
        note = "人工平仓结算：历史列表未包含该订单，已按 ordId 定向确认 OKX 成交。"
        snapshot.environment_note = f"{snapshot.environment_note} {note}".strip()
        return True

    def _apply_strategy_trade_reconciliation_result(self, result: StrategyTradeReconciliationResult) -> None:
        session = self.sessions.get(result.session_id)
        if session is None:
            return
        matching_trade = session.active_trade is not None and session.active_trade.round_id == result.round_id
        if result.environment_note:
            self._log_session_message(session, result.environment_note)
        if result.error_message:
            if matching_trade and session.active_trade is not None:
                session.active_trade.reconciliation_started = False
            self._log_session_message(session, f"历史交易结算失败：{result.error_message}")
            self._publish_session_trade_settlement_result(result.session_id, result.round_id, success=False)
            return
        if result.ledger_record is None:
            if matching_trade and session.active_trade is not None:
                session.active_trade.reconciliation_started = False
            self._log_session_message(session, "历史交易结算失败：未生成有效账本记录。")
            self._publish_session_trade_settlement_result(result.session_id, result.round_id, success=False)
            return
        self._upsert_strategy_trade_ledger_record(result.ledger_record)
        self._refresh_session_financials_from_trade_ledger(session)
        session.last_close_reason = result.ledger_record.close_reason
        self._refresh_running_session_summary()
        self._log_session_message(session, result.attribution_summary)
        self._log_session_message(session, result.cumulative_summary)
        try:
            self._apply_trader_desk_reconciliation(session, result.ledger_record)
            QuantApp._apply_semi_auto_task_settlement(self, session, result.ledger_record)
        finally:
            if matching_trade:
                self._clear_session_manual_management_state(session)
                session.active_trade = None
            # A successful reconciliation is a low-frequency close event; use
            # it to invalidate this API's cached position snapshot even when
            # the local active-trade state was already cleared.
            request_position_refresh = getattr(self, "_request_session_position_snapshot_refresh", None)
            if callable(request_position_refresh):
                request_position_refresh(session)
            self._publish_session_trade_settlement_result(result.session_id, result.round_id, success=True)

    def _apply_trader_desk_reconciliation(
        self,
        session: StrategySession,
        ledger_record: StrategyTradeLedgerRecord,
    ) -> None:
        trader_id = getattr(session, "trader_id", "").strip()
        trader_slot_id = getattr(session, "trader_slot_id", "").strip()
        if not trader_id or not trader_slot_id:
            return
        slot = self._trader_desk_slot_for_session(session.session_id, trader_slot_id)
        draft = self._trader_desk_draft_by_id(trader_id)
        run = self._trader_desk_run_by_id(trader_id, create=True)
        if slot is None or draft is None or run is None:
            return
        now = datetime.now()
        close_reason = ledger_record.close_reason or session.ended_reason or ""
        net_pnl = ledger_record.net_pnl or Decimal("0")
        is_profit = net_pnl > 0
        if "手动" in close_reason:
            slot.status = "closed_manual"
        else:
            slot.status = "closed_profit" if is_profit else "closed_loss"
        slot.quota_occupied = False
        slot.opened_at = ledger_record.opened_at or slot.opened_at
        slot.closed_at = ledger_record.closed_at
        slot.released_at = ledger_record.closed_at
        slot.entry_price = ledger_record.entry_price if ledger_record.entry_price is not None else slot.entry_price
        slot.exit_price = ledger_record.exit_price
        slot.size = ledger_record.size if ledger_record.size is not None else slot.size
        slot.net_pnl = net_pnl
        slot.close_reason = close_reason
        slot.history_record_id = ledger_record.history_record_id or session.history_record_id or ""
        run.armed_session_id = ""
        run.last_event_at = now
        run.updated_at = now
        if slot.status == "closed_loss" and draft.pause_on_stop_loss:
            run.status = "paused_loss"
            run.paused_reason = close_reason or "亏损后暂停"
            self._trader_desk_add_event(
                trader_id,
                f"亏损单已记录并暂停 | 会话={session.session_id} | 净盈亏={_format_optional_usdt_precise(net_pnl, places=2)} | 原因={close_reason or '-'}",
                level="warning",
            )
            self._save_trader_desk_snapshot()
            return
        if slot.status == "closed_profit":
            self._trader_desk_add_event(
                trader_id,
                f"盈利单已释放额度 | 会话={session.session_id} | 净盈亏={_format_optional_usdt_precise(net_pnl, places=2)}",
            )
            if not draft.auto_restart_on_profit:
                run.status = "idle"
                run.paused_reason = "盈利后等待人工继续。"
                self._save_trader_desk_snapshot()
                return
        else:
            self._trader_desk_add_event(
                trader_id,
                f"额度格已结束 | 会话={session.session_id} | 状态={slot.status} | 原因={close_reason or '-'}",
                level="warning" if slot.status == "closed_loss" else "info",
            )
        if run.status not in {"paused_manual", "paused_loss", "stopped"}:
            run.status = "running"
            run.paused_reason = ""
        self._save_trader_desk_snapshot()
        self._ensure_trader_watcher(trader_id)

    def _upsert_session_row(self, session: StrategySession, *, reorder: bool = True) -> None:
        if not QuantApp._session_matches_running_filter(self, session):
            if self.session_tree.exists(session.session_id):
                self.session_tree.delete(session.session_id)
            if reorder and hasattr(self, "_apply_running_session_tree_sort_order"):
                self._apply_running_session_tree_sort_order()
            return
        live_pnl, _ = self._session_live_pnl_snapshot(session)
        open_qty_text = self._session_open_position_amount_text(session)
        risk_amount_text = UiStrategySessionsMixin._format_optional_positive_entry_decimal(
            getattr(getattr(session, "config", None), "risk_amount", None)
        ) or "-"
        source_type = QuantApp._session_category_label(session)
        trader_label = QuantApp._session_trader_label(self, session)
        email_label = QuantApp._session_email_status_label(self, session)
        account_equity_text_provider = getattr(self, "_session_account_total_equity_text", None)
        account_equity_text = account_equity_text_provider(session) if callable(account_equity_text_provider) else "-"
        bar_label = str(getattr(getattr(session, "config", None), "bar", "") or "").strip() or "-"
        tags = ("duplicate_conflict",) if QuantApp._session_has_duplicate_launch_conflict(self, session) else ()
        recovery_summary = self._session_recovery_reason_summary(session)
        status_text = (
            f"{session.status}:{recovery_summary}"
            if session.status in {"待恢复", "恢复中"} and recovery_summary
            else session.display_status
        )
        display_financials = getattr(self, "_session_display_financials", None)
        if callable(display_financials):
            _trade_count, _win_count, _gross_pnl, _fee_total, _funding_total, display_net_pnl, display_last_pnl, _last_reason = display_financials(session)
        else:
            display_net_pnl, display_last_pnl = session.net_pnl_total, session.last_net_pnl
        runtime_risk_basis = None
        if getattr(session, "active_trade", None) is not None:
            runtime_risk_basis = UiStrategySessionsMixin._session_runtime_risk_basis_usdt(self, session)
        current_r_text = _format_optional_decimal(
            UiStrategySessionsMixin._session_runtime_risk_price_distance(session)
        )
        live_pnl_risk_basis = runtime_risk_basis if live_pnl is not None else None
        values = (
            session.session_id,
            trader_label,
            email_label,
            session.api_name or "-",
            account_equity_text,
            source_type,
            session.strategy_name,
            session.run_mode_label,
            session.symbol,
            (
                self._session_runtime_market_price_text(session)
                if callable(getattr(self, "_session_runtime_market_price_text", None))
                else "-"
            ),
            bar_label,
            _normalize_strategy_direction_label(
                getattr(session, "strategy_id", getattr(getattr(session, "config", None), "strategy_id", "")),
                getattr(session, "config", None),
                fallback=session.direction_label,
            ),
            risk_amount_text,
            open_qty_text,
            self._session_runtime_entry_price_text(session),
            self._session_runtime_stop_price_text(session),
            (
                self._session_runtime_next_stop_move_price_text(session)
                if callable(getattr(self, "_session_runtime_next_stop_move_price_text", None))
                else "-"
            ),
            self._session_runtime_take_profit_text(session),
            UiStrategySessionsMixin._session_runtime_usdt_with_r_text(
                self,
                session,
                live_pnl,
                risk_basis=live_pnl_risk_basis,
            ),
            current_r_text,
            _format_optional_usdt_precise(display_net_pnl, places=2),
            _format_optional_usdt_precise(display_last_pnl, places=2),
            status_text,
            self._format_session_started_at(session.started_at),
            UiStrategySessionsMixin._session_runtime_stop_loss_text(self, session),
        )
        if self.session_tree.exists(session.session_id):
            self.session_tree.item(session.session_id, values=values, tags=tags)
        else:
            self.session_tree.insert("", END, iid=session.session_id, values=values, tags=tags)
        if reorder and hasattr(self, "_apply_running_session_tree_sort_order"):
            self._apply_running_session_tree_sort_order()

    def _strategy_status_email_rows(self) -> list[StrategyStatusEmailRow]:
        rows: list[StrategyStatusEmailRow] = []
        for session in self.sessions.values():
            if not QuantApp._session_counts_toward_running_summary(session):
                continue
            live_pnl, _refreshed_at = self._session_live_pnl_snapshot(session)
            runtime_risk_basis = None
            if getattr(session, "active_trade", None) is not None:
                runtime_risk_basis = UiStrategySessionsMixin._session_runtime_risk_basis_usdt(self, session)
            risk_amount = UiStrategySessionsMixin._format_optional_positive_entry_decimal(
                getattr(getattr(session, "config", None), "risk_amount", None)
            ) or "-"
            recovery_summary = self._session_recovery_reason_summary(session)
            status_text = (
                f"{session.status}:{recovery_summary}"
                if session.status in {"待恢复", "恢复中"} and recovery_summary
                else session.display_status
            )
            rows.append(
                StrategyStatusEmailRow(
                    session=session.session_id or "-",
                    api=session.api_name or "-",
                    account_equity=self._session_account_total_equity_text(session),
                    strategy=(
                        f"{session.strategy_name} | {session.config.strategy_filter_summary()}"
                        if session.strategy_name else session.config.strategy_filter_summary()
                    ),
                    symbol=session.symbol or "-",
                    market_price=(
                        self._session_runtime_market_price_text(session)
                        if callable(getattr(self, "_session_runtime_market_price_text", None))
                        else "-"
                    ),
                    direction=_normalize_strategy_direction_label(
                        getattr(session, "strategy_id", getattr(getattr(session, "config", None), "strategy_id", "")),
                        getattr(session, "config", None),
                        fallback=session.direction_label,
                    ),
                    open_qty=self._session_open_position_amount_text(session),
                    entry_price=self._session_runtime_entry_price_text(session),
                    next_stop_price=(
                        self._session_runtime_next_stop_move_price_text(session)
                        if callable(getattr(self, "_session_runtime_next_stop_move_price_text", None))
                        else "-"
                    ),
                    stop_price=self._session_runtime_stop_price_text(session),
                    current_r=_format_optional_decimal(
                        UiStrategySessionsMixin._session_runtime_risk_price_distance(session)
                    ),
                    stop_amount=UiStrategySessionsMixin._session_runtime_stop_loss_text(self, session),
                    take_profit=self._session_runtime_take_profit_text(session),
                    live_pnl=UiStrategySessionsMixin._session_runtime_usdt_with_r_text(
                        self,
                        session,
                        live_pnl,
                        risk_basis=runtime_risk_basis if live_pnl is not None else None,
                    ),
                    net_pnl=_format_optional_usdt_precise(session.net_pnl_total, places=2),
                    last_net_pnl=_format_optional_usdt_precise(session.last_net_pnl, places=2),
                    status=status_text or "-",
                    started=self._format_session_started_at(session.started_at),
                    risk_amount=risk_amount,
                )
            )
        rows.sort(key=lambda row: (row.api.casefold(), row.session))
        return rows

    def _selected_session(self) -> StrategySession | None:
        selected = self.session_tree.selection()
        if not selected:
            return None
        return self.sessions.get(selected[0])

    def _schedule_selected_session_details_refresh(self, delay_ms: int = 45) -> None:
        root = getattr(self, "root", None)
        if root is None or not hasattr(root, "after"):
            self._refresh_selected_session_details()
            return
        previous_job = getattr(self, "_selected_session_detail_refresh_job", None)
        if previous_job is not None and hasattr(root, "after_cancel"):
            try:
                root.after_cancel(previous_job)
            except Exception:
                pass
        token = int(getattr(self, "_selected_session_detail_refresh_token", 0) or 0) + 1
        self._selected_session_detail_refresh_token = token

        def _run(expected_token: int = token) -> None:
            self._selected_session_detail_refresh_job = None
            if int(getattr(self, "_selected_session_detail_refresh_token", 0) or 0) != expected_token:
                return
            self._refresh_selected_session_details()

        self._selected_session_detail_refresh_job = root.after(delay_ms, _run)

    def _on_session_selected(self, *_: object) -> None:
        self._schedule_selected_session_details_refresh()

    @staticmethod
    def _session_tree_column_key(tree: ttk.Treeview | object, column_id: str) -> str:
        raw = str(column_id or "").strip()
        if not raw.startswith("#"):
            return raw
        columns: tuple[str, ...] = ()
        try:
            display_resolved = tree.cget("displaycolumns") if hasattr(tree, "cget") else getattr(tree, "displaycolumns", ())
        except Exception:
            display_resolved = ()
        if isinstance(display_resolved, str):
            normalized_display = display_resolved.strip()
            if normalized_display and normalized_display != "#all":
                columns = tuple(part for part in normalized_display.split() if str(part).strip())
        elif isinstance(display_resolved, (tuple, list)):
            display_parts = tuple(str(part) for part in display_resolved if str(part).strip())
            if display_parts and display_parts != ("#all",):
                columns = display_parts
        try:
            resolved = tree.cget("columns") if hasattr(tree, "cget") else getattr(tree, "columns", ())
        except Exception:
            resolved = ()
        if not columns:
            if isinstance(resolved, str):
                columns = tuple(part for part in resolved.split() if str(part).strip())
            elif isinstance(resolved, (tuple, list)):
                columns = tuple(str(part) for part in resolved if str(part).strip())
        if not columns:
            columns = UiStrategySessionsMixin._running_session_all_columns()
        try:
            index = int(raw[1:]) - 1
        except ValueError:
            return raw
        if 0 <= index < len(columns):
            return columns[index]
        return raw

    @staticmethod
    def _session_tree_double_click_hint(column_id: str) -> str:
        return {
            "#1": "双击打开这条会话的独立日志",
            "#2": "双击打开并定位对应交易员",
            "#3": "双击切换当前会话发邮件开关",
            "#5": "双击查看该 API 的账户权益曲线",
            "#9": "双击打开这条策略的实时K线图",
            "#15": "双击查看这条会话的净盈亏明细",
            "#16": "双击查看最近一笔净盈亏明细",
            "session": "双击打开这条会话的独立日志",
            "trader": "双击打开并定位对应交易员",
            "email": "双击切换当前会话发邮件开关",
            "account_equity": "双击查看该 API 的账户权益曲线",
            "symbol": "双击打开这条策略的实时K线图",
            "pnl": "双击查看这条会话的净盈亏明细",
            "last_pnl": "双击查看最近一笔净盈亏明细",
        }.get(str(column_id or "").strip(), "")

    @staticmethod
    def _session_trade_detail_reason_text(record: StrategyTradeLedgerRecord) -> str:
        reason = str(record.close_reason or "").strip()
        note = str(record.summary_note or "").strip()
        status = str(record.stop_execution_status or "").strip().upper()
        if status and record.stop_overrun_usdt is not None:
            reason = f"{reason} | 止损执行={status} 超额{record.stop_overrun_usdt:.2f}U"
        if reason and note and note != reason:
            return f"{reason} | {note}"
        return reason or note or "-"

    @staticmethod
    def _session_trade_detail_risk_basis(
        session: StrategySession,
        record: StrategyTradeLedgerRecord,
    ) -> Decimal | None:
        """Resolve the R denominator used by the session PnL detail dialog."""
        planned = getattr(record, "planned_initial_risk_usdt", None)
        if planned is not None and planned > 0:
            return planned
        configured = getattr(getattr(session, "config", None), "risk_amount", None)
        if configured is not None and configured > 0:
            return configured
        return None

    @staticmethod
    def _session_trade_detail_hold_duration(record: StrategyTradeLedgerRecord) -> str:
        opened_at = record.opened_at
        closed_at = record.closed_at
        if opened_at is None or closed_at is None:
            return "-"
        try:
            seconds = int((closed_at - opened_at).total_seconds())
        except (AttributeError, TypeError, ValueError, OverflowError):
            return "-"
        if seconds < 0:
            return "-"
        return format_duration_cn_compact(seconds)

    def _session_trade_detail_records(
        self,
        session: StrategySession,
        *,
        latest_only: bool = False,
    ) -> list[StrategyTradeLedgerRecord]:
        records = list(self._strategy_live_chart_ledger_records(session))
        if not latest_only or not records:
            return records
        latest_record = max(records, key=lambda item: (item.closed_at or datetime.min, item.record_id))
        return [latest_record]

    def _session_trade_detail_instruments(self, session: StrategySession) -> dict[str, Instrument]:
        snapshot = self._positions_snapshot_for_session(session)
        instruments = dict(getattr(snapshot, "position_instruments", {}) or {})
        if not instruments:
            instruments = dict(getattr(self, "_position_instruments", {}) or {})
        return instruments

    def _session_trade_detail_size_text(
        self,
        session: StrategySession,
        record: StrategyTradeLedgerRecord,
        *,
        instruments: dict[str, Instrument] | None = None,
    ) -> str:
        if record.size is None:
            return "-"
        inst_id = _session_trade_inst_id(session) or str(record.symbol or "").strip().upper()
        if not inst_id:
            return _format_optional_decimal(record.size)
        # This runs on Tk's UI thread.  Never wait for a network request here:
        # first paint uses the local cache (or a "张" fallback), and any
        # missing contract metadata is fetched in the background afterwards.
        resolved_instruments = instruments if instruments is not None else self._session_trade_detail_instruments(session)
        amount, currency = _history_display_amount(
            inst_id=inst_id,
            inst_type=infer_inst_type(inst_id),
            size=record.size,
            reference_price=record.entry_price or record.exit_price,
            instruments=resolved_instruments,
            use_swap_contract_fallback=True,
        )
        if amount is None:
            return _format_optional_decimal(record.size)
        normalized_direction = str(record.direction_label or "").strip()
        if "空" in normalized_direction:
            amount = -abs(amount)
        else:
            amount = abs(amount)
        return _format_history_size_amount(amount, currency)

    def _populate_session_trade_detail_tree(
        self,
        tree: ttk.Treeview,
        session: StrategySession,
        records: list[StrategyTradeLedgerRecord],
    ) -> None:
        tree.delete(*tree.get_children())
        instruments = self._session_trade_detail_instruments(session)
        for index, record in enumerate(records, start=1):
            fee_total = (record.entry_fee or Decimal("0")) + (record.exit_fee or Decimal("0"))
            net_pnl = record.net_pnl or Decimal("0")
            risk_basis = self._session_trade_detail_risk_basis(session, record)
            if net_pnl > 0:
                row_tag = "trade_profit"
            elif net_pnl < 0:
                row_tag = "trade_loss"
            else:
                row_tag = "trade_flat"
            tree.insert(
                "",
                END,
                iid=record.record_id,
                values=(
                    index,
                    record.session_id or "-",
                    record.direction_label or "-",
                    _format_history_datetime(record.opened_at),
                    _format_optional_decimal(record.entry_price),
                    self._session_trade_detail_size_text(session, record, instruments=instruments),
                    _format_history_datetime(record.closed_at),
                    self._session_trade_detail_hold_duration(record),
                    _format_optional_decimal(record.exit_price),
                    _format_optional_usdt_precise(fee_total, places=2),
                    _format_optional_usdt_precise(record.funding_fee or Decimal("0"), places=2),
                    _format_optional_usdt_precise(record.gross_pnl or Decimal("0"), places=2),
                    format_report_pnl_with_r(net_pnl, risk_basis),
                    self._session_trade_detail_reason_text(record),
                ),
                tags=(row_tag,),
            )

    def _request_session_trade_detail_instrument_refresh(
        self,
        session: StrategySession,
        records: list[StrategyTradeLedgerRecord],
        *,
        latest_only: bool,
    ) -> bool:
        cached = self._session_trade_detail_instruments(session)
        inst_ids = {
            str(record.symbol or _session_trade_inst_id(session) or "").strip().upper()
            for record in records
            if record.size is not None
        }
        missing = sorted(inst_id for inst_id in inst_ids if inst_id and inst_id not in cached)
        if not missing:
            return False

        inflight = getattr(self, "_session_trade_detail_instrument_fetch_inflight", None)
        if not isinstance(inflight, set):
            inflight = set()
            self._session_trade_detail_instrument_fetch_inflight = inflight
        requested = [inst_id for inst_id in missing if inst_id not in inflight]
        if not requested:
            return bool(missing)
        inflight.update(requested)
        session_id = session.session_id

        def _apply(loaded: dict[str, Instrument]) -> None:
            active_inflight = getattr(self, "_session_trade_detail_instrument_fetch_inflight", None)
            if isinstance(active_inflight, set):
                active_inflight.difference_update(requested)
            if loaded:
                refreshed_cache = dict(getattr(self, "_position_instruments", {}) or {})
                refreshed_cache.update(loaded)
                self._position_instruments = refreshed_cache
            window = getattr(self, "_session_trade_detail_window", None)
            tree = getattr(self, "_session_trade_detail_tree", None)
            if (
                window is None
                or not _widget_exists(window)
                or tree is None
                or not _widget_exists(tree)
                or getattr(self, "_session_trade_detail_context_session_id", None) != session_id
            ):
                return
            current_session = self.sessions.get(session_id)
            if current_session is None:
                return
            current_records = self._session_trade_detail_records(current_session, latest_only=latest_only)
            self._populate_session_trade_detail_tree(tree, current_session, current_records)
            summary_label = getattr(self, "_session_trade_detail_summary_label", None)
            if summary_label is not None and _widget_exists(summary_label):
                summary_label.configure(text="合约数量换算已从缓存更新。" if loaded else "合约数量按张数显示。")

        def _worker() -> None:
            loaded: dict[str, Instrument] = {}
            for inst_id in requested:
                try:
                    instrument = self.client.get_instrument(inst_id)
                except Exception:
                    continue
                if instrument is not None:
                    loaded[inst_id] = instrument
            root = getattr(self, "root", None)
            if root is not None and hasattr(root, "after"):
                try:
                    root.after(0, lambda: _apply(loaded))
                    return
                except Exception:
                    pass

        try:
            threading.Thread(target=_worker, daemon=True).start()
        except RuntimeError:
            inflight.difference_update(requested)
            return False
        return True

    def _build_session_trade_detail_header_text(
        self,
        session: StrategySession,
        records: list[StrategyTradeLedgerRecord],
        *,
        latest_only: bool = False,
    ) -> str:
        bar_text = str(getattr(getattr(session, "config", None), "bar", "") or "").strip() or "-"
        if not records:
            empty_label = "最近一笔" if latest_only else "当前"
            return (
                f"会话 {session.session_id} | {session.symbol} | {bar_text} | {session.direction_label or '-'} | "
                f"{empty_label}还没有已平仓账本记录"
            )
        win_count = sum(1 for item in records if (item.net_pnl or Decimal("0")) > 0)
        loss_count = sum(1 for item in records if (item.net_pnl or Decimal("0")) < 0)
        flat_count = sum(1 for item in records if (item.net_pnl or Decimal("0")) == 0)
        net_total = sum(((item.net_pnl or Decimal("0")) for item in records), Decimal("0"))
        risk_total = sum(
            (
                risk_basis
                for item in records
                for risk_basis in (self._session_trade_detail_risk_basis(session, item),)
                if risk_basis is not None
            ),
            Decimal("0"),
        )
        status_parts = [f"盈利 {win_count}", f"亏损 {loss_count}"]
        if flat_count:
            status_parts.append(f"保本 {flat_count}")
        range_part = f"最近一笔 {len(records)} 单" if latest_only else f"累计平仓 {len(records)} 单"
        record_session_ids = {str(item.session_id or "").strip() for item in records if str(item.session_id or "").strip()}
        if record_session_ids == {session.session_id}:
            scope_text = f"会话 {session.session_id}"
        else:
            scope_text = f"策略链路累计 {len(record_session_ids)} 个会话（当前 {session.session_id}）"
        header_text = (
            f"{scope_text} | {session.symbol} | {bar_text} | {session.direction_label or '-'} | "
            f"{range_part} | {' | '.join(status_parts)} | 净盈亏 {format_report_pnl_with_r(net_total, risk_total)}"
        )
        return header_text

    def _close_session_trade_detail_window(self) -> None:
        window = getattr(self, "_session_trade_detail_window", None)
        if window is not None and _widget_exists(window):
            window.destroy()
        self._session_trade_detail_window = None
        self._session_trade_detail_tree = None
        self._session_trade_detail_context_label = None
        self._session_trade_detail_summary_label = None
        self._session_trade_detail_context_session_id = None
        self._session_trade_detail_context_latest_only = False

    def _open_session_trade_detail_window(self, session: StrategySession, *, latest_only: bool = False) -> None:
        records = self._session_trade_detail_records(session, latest_only=latest_only)
        if not records:
            messagebox.showinfo(
                "净盈亏明细",
                "当前会话还没有已平仓账本记录，等产生净盈亏后这里会显示明细。",
                parent=self.root,
            )
            return

        window = getattr(self, "_session_trade_detail_window", None)
        tree = getattr(self, "_session_trade_detail_tree", None)
        context_label = getattr(self, "_session_trade_detail_context_label", None)
        summary_label = getattr(self, "_session_trade_detail_summary_label", None)
        if window is None or not _widget_exists(window) or tree is None or not _widget_exists(tree):
            window = Toplevel(self.root)
            apply_window_icon(window)
            apply_adaptive_window_geometry(
                window,
                width_ratio=0.84,
                height_ratio=0.66,
                min_width=1160,
                min_height=460,
                max_width=1780,
                max_height=980,
            )
            container = ttk.Frame(window, padding=(8, 6))
            container.pack(fill="both", expand=True)
            container.columnconfigure(0, weight=1)
            container.rowconfigure(1, weight=1)

            header = ttk.Frame(container)
            header.grid(row=0, column=0, sticky="ew", pady=(0, 4))
            header.columnconfigure(0, weight=1)
            context_label = ttk.Label(header, justify="left")
            context_label.grid(row=0, column=0, sticky="w")
            summary_label = ttk.Label(header, justify="left")
            summary_label.grid(row=1, column=0, sticky="w")
            ttk.Button(header, text="关闭", command=self._close_session_trade_detail_window).grid(
                row=0,
                column=1,
                rowspan=2,
                sticky="e",
            )

            table_frame = ttk.Frame(container)
            table_frame.grid(row=1, column=0, sticky="nsew")
            table_frame.columnconfigure(0, weight=1)
            table_frame.rowconfigure(0, weight=1)

            tree = ttk.Treeview(
                table_frame,
                columns=(
                    "seq",
                    "source_session",
                    "direction",
                    "opened",
                    "entry",
                    "size",
                    "closed",
                    "holding",
                    "exit",
                    "fee",
                    "funding",
                    "gross",
                    "net",
                    "reason",
                ),
                show="headings",
                selectmode="browse",
            )
            headings = {
                "seq": "序号",
                "source_session": "所属会话",
                "direction": "方向",
                "opened": "进场时间",
                "entry": "进场价格",
                "size": "开仓数量",
                "closed": "出场时间",
                "holding": "持仓时间",
                "exit": "出场价格",
                "fee": "手续费",
                "funding": "资金费",
                "gross": "毛盈亏",
                "net": "净盈亏",
                "reason": "原因",
            }
            for column_id, text in headings.items():
                tree.heading(column_id, text=text)
            tree.column("seq", width=60, anchor="center")
            tree.column("source_session", width=82, anchor="center")
            tree.column("direction", width=72, anchor="center")
            tree.column("opened", width=150, anchor="center")
            tree.column("entry", width=102, anchor="e")
            tree.column("size", width=102, anchor="e")
            tree.column("closed", width=150, anchor="center")
            tree.column("holding", width=110, anchor="center")
            tree.column("exit", width=102, anchor="e")
            tree.column("fee", width=90, anchor="e")
            tree.column("funding", width=90, anchor="e")
            tree.column("gross", width=96, anchor="e")
            tree.column("net", width=170, anchor="e")
            tree.column("reason", width=220, anchor="center")
            tree.tag_configure("trade_profit", foreground="#1a7f37")
            tree.tag_configure("trade_loss", foreground="#d1242f")
            tree.tag_configure("trade_flat", foreground="#9a6700")
            tree.grid(row=0, column=0, sticky="nsew")

            scroll_y = ttk.Scrollbar(table_frame, orient="vertical", command=tree.yview)
            scroll_x = ttk.Scrollbar(table_frame, orient="horizontal", command=tree.xview)
            tree.configure(yscrollcommand=scroll_y.set, xscrollcommand=scroll_x.set)
            scroll_y.grid(row=0, column=1, sticky="ns")
            scroll_x.grid(row=1, column=0, sticky="ew")

            window.protocol("WM_DELETE_WINDOW", self._close_session_trade_detail_window)
            self._session_trade_detail_window = window
            self._session_trade_detail_tree = tree
            self._session_trade_detail_context_label = context_label
            self._session_trade_detail_summary_label = summary_label

        header_text = self._build_session_trade_detail_header_text(session, records, latest_only=latest_only)
        title_prefix = "最近一笔净盈亏明细" if latest_only else "净盈亏明细"
        window.title(f"{title_prefix} | {session.session_id} | {session.symbol}")
        self._session_trade_detail_context_session_id = session.session_id
        self._session_trade_detail_context_latest_only = latest_only
        if context_label is not None and _widget_exists(context_label):
            context_label.configure(text=header_text)
        if summary_label is not None and _widget_exists(summary_label):
            summary_label.configure(text="")
        self._populate_session_trade_detail_tree(tree, session, records)
        if self._request_session_trade_detail_instrument_refresh(
            session,
            records,
            latest_only=latest_only,
        ):
            if summary_label is not None and _widget_exists(summary_label):
                summary_label.configure(text="正在后台补充合约数量换算，盈亏数据已立即显示。")
        window.deiconify()
        window.lift()
        window.focus_force()

    def _session_open_position_amount_text(self, session: StrategySession) -> str:
        last_message = str(getattr(session, "last_message", "") or "").strip()
        runtime_status = str(getattr(session, "runtime_status", "") or "").strip()
        if getattr(session, "active_trade", None) is None and (
            runtime_status in {"等待信号", "已停止"}
            or QuantApp._session_message_marks_trade_terminal(last_message)
        ):
            return "-"
        snapshot = self._positions_snapshot_for_session(session)
        if snapshot is None:
            return "-"
        matched_positions = [
            position
            for position in snapshot.positions
            if (
                position.position != 0
                and _position_matches_session_live_pnl(
                    position,
                    trade_inst_id=_session_trade_inst_id(session),
                    expected_sides=_session_expected_position_sides(session),
                )
            )
        ]
        if not matched_positions:
            return "-"
        totals: dict[str, Decimal] = {}
        instruments = dict(getattr(snapshot, "position_instruments", {}) or {})
        if not instruments:
            instruments = dict(getattr(self, "_position_instruments", {}) or {})
        for position in matched_positions:
            amount, currency = _position_signed_display_amount(position, instruments)
            if amount is None:
                continue
            normalized_currency = str(currency or "").strip().upper()
            key = normalized_currency or _extract_asset_key(position.inst_id).upper() or position.inst_id
            totals[key] = totals.get(key, Decimal("0")) + amount
        if not totals:
            return "-"
        parts: list[str] = []
        for currency in sorted(totals.keys()):
            amount = totals[currency]
            amount_text = _format_optional_decimal_capped(amount, places=4)
            parts.append(f"{amount_text} {currency}".strip())
        return " / ".join(parts)

    def _show_session_tree_hover_tip(self, text: str, *, x_root: int, y_root: int) -> None:
        if not text:
            self._hide_session_tree_hover_tip()
            return
        if self._session_tree_hover_tip_window is None or not self._session_tree_hover_tip_window.winfo_exists():
            window = Toplevel(self.root)
            window.withdraw()
            window.overrideredirect(True)
            window.attributes("-topmost", True)
            label = ttk.Label(window, text=text, padding=(8, 4), relief="solid", borderwidth=1)
            label.pack()
            self._session_tree_hover_tip_window = window
            self._session_tree_hover_tip_label = label
        else:
            window = self._session_tree_hover_tip_window
            label = self._session_tree_hover_tip_label
            if label is not None:
                label.configure(text=text)
        if window is None:
            return
        window.geometry(f"+{x_root + 12}+{y_root + 16}")
        window.deiconify()

    def _hide_session_tree_hover_tip(self) -> None:
        window = self._session_tree_hover_tip_window
        if window is not None and window.winfo_exists():
            window.withdraw()
        self._session_tree_hover_tip_column = ""

    def _on_session_tree_hover(self, event: object) -> None:
        tree = self.session_tree
        try:
            x = int(getattr(event, "x", 0) or 0)
            y = int(getattr(event, "y", 0) or 0)
            x_root = int(getattr(event, "x_root", 0) or 0)
            y_root = int(getattr(event, "y_root", 0) or 0)
            region = str(tree.identify_region(x, y))
            column_id = str(tree.identify_column(x))
        except Exception:
            self._hide_session_tree_hover_tip()
            return
        if region != "heading":
            self._hide_session_tree_hover_tip()
            return
        resolved_key = QuantApp._session_tree_column_key(tree, column_id)
        tip_text = QuantApp._session_tree_double_click_hint(resolved_key)
        # Numeric hints are kept for older integrations, but must not be
        # applied to the newly inserted stop/risk columns after display-column
        # reordering.
        if not tip_text and resolved_key not in {"stop_price", "stop_amount", "take_profit"}:
            tip_text = QuantApp._session_tree_double_click_hint(column_id)
        if not tip_text:
            self._hide_session_tree_hover_tip()
            return
        self._session_tree_hover_tip_column = column_id
        self._show_session_tree_hover_tip(tip_text, x_root=x_root, y_root=y_root)

    def _on_session_tree_hover_leave(self, *_: object) -> None:
        self._hide_session_tree_hover_tip()

    def _on_session_tree_double_click(self, event: object) -> str | None:
        tree = self.session_tree
        try:
            column_id = str(tree.identify_column(getattr(event, "x", 0) or 0))
            row_id = str(tree.identify_row(getattr(event, "y", 0) or 0)).strip()
        except Exception:
            return None
        if not row_id:
            return None
        session = self.sessions.get(row_id)
        if session is None:
            return None
        column_key = QuantApp._session_tree_column_key(tree, column_id)
        if column_key == "session":
            self.open_strategy_session_log(session.session_id)
            return "break"
        if column_key == "trader":
            trader_id = str(getattr(session, "trader_id", "") or "").strip()
            if trader_id:
                self.open_trader_desk_window_for_trader(trader_id)
                return "break"
            return None
        if column_key == "email":
            self._set_selected_session_email_notifications(not bool(getattr(session, "email_notifications_enabled", True)))
            return "break"
        if column_key == "account_equity":
            self.open_account_equity_curve_window_for_session(session)
            return "break"
        if column_key == "symbol":
            self.open_strategy_live_chart_window(session.session_id)
            return "break"
        if column_key == "pnl":
            self._open_session_trade_detail_window(session, latest_only=False)
            return "break"
        if column_key == "last_pnl":
            self._open_session_trade_detail_window(session, latest_only=True)
            return "break"
        return None

    def _refresh_selected_session_details(self) -> None:
        self._selected_session_detail_refresh_job = None
        self._selected_session_detail_refresh_token = int(getattr(self, "_selected_session_detail_refresh_token", 0) or 0) + 1
        session = self._selected_session()
        if session is None:
            self.selected_session_text.set(self._default_selected_session_text())
            self._set_readonly_text(self._selected_session_detail, self.selected_session_text.get())
            self._selected_session_detail_session_id = None
            return

        preserve_scroll = session.session_id == self._selected_session_detail_session_id
        live_pnl, live_pnl_refreshed_at = self._session_live_pnl_snapshot(session)
        display_financials = getattr(self, "_session_display_financials", None)
        if callable(display_financials):
            (
                display_trade_count,
                display_win_count,
                display_gross_pnl,
                display_fee_total,
                display_funding_total,
                display_net_pnl,
                display_last_pnl,
                display_last_reason,
            ) = display_financials(session)
        else:
            (
                display_trade_count,
                display_win_count,
                display_gross_pnl,
                display_fee_total,
                display_funding_total,
                display_net_pnl,
                display_last_pnl,
                display_last_reason,
            ) = (
                session.trade_count,
                session.win_count,
                session.gross_pnl_total,
                session.fee_total,
                session.funding_total,
                session.net_pnl_total,
                session.last_net_pnl,
                session.last_close_reason,
            )
        duplicate_warning = QuantApp._build_duplicate_launch_conflict_warning(
            session,
            QuantApp._duplicate_launch_conflicts_for(self, session),
        )
        detail_text = self._build_strategy_detail_text(
            session_id=session.session_id,
            api_name=session.api_name,
            status=session.status,
            runtime_status=session.runtime_status,
            strategy_id=session.strategy_id,
            strategy_name=session.strategy_name,
            symbol=session.symbol,
            direction_label=session.direction_label,
            run_mode_label=session.run_mode_label,
            started_at=session.started_at,
            stopped_at=session.stopped_at,
            ended_reason=session.ended_reason,
            config_snapshot=_serialize_strategy_config_snapshot(session.config),
            log_file_path=session.log_file_path,
            last_message=session.last_message,
            last_message_at=session.last_message_at,
            recovery_note=self._session_recovery_reason_text(session),
            heartbeat_note=self._session_runtime_heartbeat_note(session)
            if self._session_runtime_heartbeat_expected(session) or session.last_runtime_heartbeat_at is not None
            else "",
            trade_count=display_trade_count,
            win_count=display_win_count,
            gross_pnl_total=display_gross_pnl,
            fee_total=display_fee_total,
            funding_total=display_funding_total,
            net_pnl_total=display_net_pnl,
            last_net_pnl=display_last_pnl,
            last_close_reason=display_last_reason,
            live_pnl=live_pnl,
            live_pnl_refreshed_at=live_pnl_refreshed_at,
            position_cache_note=self._session_position_cache_note(session),
            duplicate_warning=duplicate_warning,
            email_status_label=QuantApp._session_email_status_label(self, session),
            global_email_enabled=self.notify_enabled.get(),
        )
        current_text = self.selected_session_text.get() if hasattr(self.selected_session_text, "get") else ""
        if preserve_scroll and current_text == detail_text:
            self._selected_session_detail_session_id = session.session_id
            return
        self.selected_session_text.set(detail_text)
        self._set_readonly_text(
            self._selected_session_detail,
            self.selected_session_text.get(),
            preserve_scroll=preserve_scroll,
        )
        self._selected_session_detail_session_id = session.session_id

    @staticmethod
    def _snapshot_optional_text(snapshot: dict[str, object], key: str) -> str | None:
        value = snapshot.get(key)
        if value is None:
            return None
        text = str(value).strip()
        return text or None

    @staticmethod
    def _snapshot_text(snapshot: dict[str, object], key: str, default: str = "-") -> str:
        value = QuantApp._snapshot_optional_text(snapshot, key)
        return value if value is not None else default

    @staticmethod
    def _snapshot_int(snapshot: dict[str, object], key: str, default: int = 0) -> int:
        value = snapshot.get(key, default)
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _bool_label(value: object) -> str:
        if isinstance(value, str):
            normalized = value.strip().lower()
            return "开启" if normalized in {"1", "true", "yes", "on", "开启"} else "关闭"
        return "开启" if bool(value) else "关闭"

    @staticmethod
    def _max_entries_detail_label(value: int) -> str:
        return "不限" if value <= 0 else f"{value}次"

    @staticmethod
    def _startup_chase_window_detail_label(seconds: int) -> str:
        if seconds <= 0:
            return "关闭（启动不追老信号）"
        return f"{seconds}秒"

    def _build_strategy_detail_text(
        self,
        *,
        session_id: str,
        api_name: str,
        status: str,
        strategy_id: str,
        strategy_name: str,
        symbol: str,
        direction_label: str,
        run_mode_label: str,
        started_at: datetime,
        stopped_at: datetime | None,
        ended_reason: str,
        config_snapshot: dict[str, object],
        log_file_path: str | Path | None = None,
        record_id: str | None = None,
        updated_at: datetime | None = None,
        runtime_status: str | None = None,
        last_message: str = "",
        last_message_at: datetime | None = None,
        recovery_note: str = "",
        heartbeat_note: str = "",
        trade_count: int = 0,
        win_count: int = 0,
        gross_pnl_total: Decimal = Decimal("0"),
        fee_total: Decimal = Decimal("0"),
        funding_total: Decimal = Decimal("0"),
        net_pnl_total: Decimal = Decimal("0"),
        last_net_pnl: Decimal | None = None,
        last_close_reason: str = "",
        live_pnl: Decimal | None = None,
        live_pnl_refreshed_at: datetime | None = None,
        position_cache_note: str = "",
        duplicate_warning: str = "",
        email_status_label: str = "-",
        global_email_enabled: bool = False,
    ) -> str:
        try:
            definition = get_strategy_definition(strategy_id)
            summary = definition.summary
            rule_description = definition.rule_description
            parameter_hint = definition.parameter_hint
        except KeyError:
            summary = "历史记录中的策略定义已不存在，保留原始参数供溯源。"
            rule_description = "-"
            parameter_hint = "-"
        snapshot = dict(config_snapshot or {})
        signal_inst_id = self._snapshot_optional_text(snapshot, "inst_id") or ""
        trade_inst_id = self._snapshot_optional_text(snapshot, "trade_inst_id")
        display_symbol = symbol or self._format_strategy_symbol_display(signal_inst_id, trade_inst_id)
        ema_period = self._snapshot_int(snapshot, "ema_period")
        trend_ema_period = self._snapshot_int(snapshot, "trend_ema_period")
        entry_reference_ema_period = self._snapshot_int(snapshot, "entry_reference_ema_period")
        environment_label = _reverse_lookup_label(
            ENV_OPTIONS,
            self._snapshot_text(snapshot, "environment", ""),
            self._snapshot_text(snapshot, "environment"),
        )
        trade_mode_label = _reverse_lookup_label(
            TRADE_MODE_OPTIONS,
            self._snapshot_text(snapshot, "trade_mode", ""),
            self._snapshot_text(snapshot, "trade_mode"),
        )
        position_mode_label = _reverse_lookup_label(
            POSITION_MODE_OPTIONS,
            self._snapshot_text(snapshot, "position_mode", ""),
            self._snapshot_text(snapshot, "position_mode"),
        )
        signal_mode_label = _reverse_lookup_label(
            SIGNAL_LABEL_TO_VALUE,
            self._snapshot_text(snapshot, "signal_mode", ""),
            direction_label or self._snapshot_text(snapshot, "signal_mode"),
        )
        trigger_type_label = _reverse_lookup_label(
            TRIGGER_TYPE_OPTIONS,
            self._snapshot_text(snapshot, "tp_sl_trigger_type", ""),
            self._snapshot_text(snapshot, "tp_sl_trigger_type"),
        )
        entry_side_mode_label = _reverse_lookup_label(
            ENTRY_SIDE_MODE_OPTIONS,
            self._snapshot_text(snapshot, "entry_side_mode", ""),
            self._snapshot_text(snapshot, "entry_side_mode"),
        )
        take_profit_mode_label = _reverse_lookup_label(
            TAKE_PROFIT_MODE_OPTIONS,
            self._snapshot_text(snapshot, "take_profit_mode", "dynamic"),
            self._snapshot_text(snapshot, "take_profit_mode", "dynamic"),
        )
        tp_sl_mode_label = _launcher_tp_sl_mode_label(self._snapshot_text(snapshot, "tp_sl_mode"))
        max_entries_per_trend = self._snapshot_int(snapshot, "max_entries_per_trend")
        startup_window_seconds = self._snapshot_int(snapshot, "startup_chase_window_seconds") or 0
        dynamic_take_profit_enabled = strategy_uses_parameter(strategy_id, "take_profit_mode") and self._snapshot_text(
            snapshot,
            "take_profit_mode",
            "dynamic",
        ) == "dynamic"

        lines: list[str] = []

        def _time_stop_break_even_detail_text() -> str:
            bars = max(self._snapshot_int(snapshot, "time_stop_break_even_bars", 10), 0)
            if snapshot.get("time_stop_break_even_enabled", False):
                return f"开启，持仓满 {bars} 根K线且已达到净保本后，再把止损抬到保本位"
            return f"关闭（当前设定 {bars} 根，仅保存参数，不会启用）"

        def _trend_ema_exit_detail_text() -> str:
            trigger_r = max(self._snapshot_int(snapshot, "trend_ema_close_exit_after_trigger_r", 5), 1)
            if snapshot.get("trend_ema_close_exit_after_trigger_r_enabled", False):
                return f"开启，达到 {trigger_r}R 后，若收盘跌破趋势EMA则平仓"
            return f"关闭（当前设定 {trigger_r}R，仅保存参数，不会启用）"

        def _dynamic_protection_detail_rows() -> list[str]:
            rules = normalize_dynamic_protection_rules(snapshot.get("dynamic_protection_rules"))
            if rules:
                rule_text = " / ".join(
                    describe_dynamic_protection_rules(
                        rules,
                        fee_offset_enabled=bool(snapshot.get("dynamic_fee_offset_enabled", True)),
                    )
                )
            elif "ema55_slope_lock_profit_trigger_r" in snapshot:
                rule_text = (
                    f"{max(int(snapshot.get('dynamic_break_even_trigger_r', 2) or 2), 1)}R -> 保本"
                    + (" + 双向手续费" if bool(snapshot.get("dynamic_fee_offset_enabled", True)) else "")
                    + " / "
                    + f"{max(int(snapshot.get('ema55_slope_lock_profit_trigger_r', 2) or 2), 2)}R -> "
                    + f"锁 {max(int(snapshot.get('dynamic_first_lock_r', 0) or 0), 0)}R"
                    + (" + 双向手续费" if bool(snapshot.get("dynamic_fee_offset_enabled", True)) else "")
                    + f"；之后每 {max(int(snapshot.get('dynamic_trailing_step_r', 1) or 1), 1)}R 再上移 "
                    + f"{max(int(snapshot.get('dynamic_trailing_step_r', 1) or 1), 1)}R"
                )
            else:
                rule_text = (
                    f"2R保本开关：{self._bool_label(snapshot.get('dynamic_two_r_break_even', True))}"
                )
            rows = [
                f"动态保护规则：{rule_text}",
                f"时间保本：{_time_stop_break_even_detail_text()}",
            ]
            if strategy_uses_parameter(strategy_id, "trend_ema_close_exit_after_trigger_r_enabled"):
                rows.append(f"趋势EMA离场：{_trend_ema_exit_detail_text()}")
            return rows

        def add_section(title: str, rows: list[str]) -> None:
            visible_rows = [row for row in rows if row]
            if not visible_rows:
                return
            if lines:
                lines.append("")
            lines.append(f"【{title}】")
            lines.extend(visible_rows)

        overview_rows = []
        if record_id:
            overview_rows.append(f"记录ID：{record_id}")
        overview_rows.extend(
            [
                f"会话：{session_id or '-'}",
                f"策略：{strategy_name or '-'}",
                f"API配置：{api_name or '-'}",
                f"状态：{status or '-'}",
                f"最近运行状态：{runtime_status}" if runtime_status and status == "运行中" else "",
                f"运行模式：{run_mode_label or '-'}",
                f"交易环境：{environment_label or '-'}",
                position_cache_note or "",
                f"邮件通知：{email_status_label or '-'}（全局{'开启' if global_email_enabled else '关闭'}）"
                if record_id is None
                else "",
                f"启动时间：{_format_history_datetime(started_at)}",
                f"停止时间：{_format_history_datetime(stopped_at)}" if stopped_at is not None else "",
                f"最近更新：{_format_history_datetime(updated_at)}" if updated_at is not None else "",
                f"独立日志：{_coerce_log_file_path(log_file_path) or '-'}",
                f"待恢复原因：{recovery_note}" if recovery_note and status == "待恢复" else "",
                f"恢复说明：{recovery_note}" if recovery_note and status == "恢复中" else "",
                heartbeat_note,
                f"最近日志时间：{_format_history_datetime(last_message_at)}" if last_message_at is not None else "",
                f"最近日志：{last_message}" if last_message else "",
                f"结束原因：{ended_reason}" if ended_reason and not (recovery_note and status in {"待恢复", "恢复中"}) else "",
                duplicate_warning,
            ]
        )
        add_section("运行概览", overview_rows)

        pnl_rows = [
            f"交易次数：{trade_count}",
            f"胜率：{_format_ratio(Decimal(win_count) / Decimal(trade_count), places=2) if trade_count else '-'}",
        ]
        if record_id is None:
            live_pnl_text = _format_optional_usdt_precise(live_pnl, places=2)
            if live_pnl_refreshed_at is not None:
                live_pnl_text += f"（参考持仓 {live_pnl_refreshed_at.strftime('%H:%M:%S')}）"
            pnl_rows.append(f"实时浮盈亏：{live_pnl_text}")
        pnl_rows.extend(
            [
                f"毛盈亏：{_format_optional_usdt_precise(gross_pnl_total, places=2)}",
                f"手续费：{_format_optional_usdt_precise(fee_total, places=2)}",
                f"资金费：{_format_optional_usdt_precise(funding_total, places=2)}",
                f"净盈亏：{_format_optional_usdt_precise(net_pnl_total, places=2)}",
                f"上次净盈亏：{_format_optional_usdt_precise(last_net_pnl, places=2)}",
                f"最近结论：{last_close_reason}" if last_close_reason else "",
            ]
        )
        add_section("收益概览", pnl_rows)

        parameter_rows = [
            f"交易标的：{display_symbol or '-'}",
            f"方向：{signal_mode_label or direction_label or '-'}",
            f"交易模式 / 持仓模式：{trade_mode_label or '-'} / {position_mode_label or '-'}",
            f"K线周期：{self._snapshot_text(snapshot, 'bar')}",
            f"快线均线：{(self._snapshot_text(snapshot, 'ema_type', 'ema') or 'ema').upper()}{ema_period or '-'}",
            f"趋势均线：{(self._snapshot_text(snapshot, 'trend_ema_type', 'ema') or 'ema').upper()}{trend_ema_period or '-'}",
        ]
        if strategy_uses_parameter(strategy_id, "entry_reference_ema_period"):
            entry_reference_type = (
                self._snapshot_text(
                    snapshot,
                    "entry_reference_ema_type",
                    self._snapshot_text(snapshot, "ema_type", "ema"),
                )
                or self._snapshot_text(snapshot, "ema_type", "ema")
                or "ema"
            ).upper()
            if entry_reference_ema_period > 0:
                entry_reference_label = f"{entry_reference_type}{entry_reference_ema_period}"
            else:
                fast_type = (self._snapshot_text(snapshot, "ema_type", "ema") or "ema").upper()
                entry_reference_label = f"跟随快线({fast_type}{ema_period or '-'})"
            parameter_rows.append(f"{self._entry_reference_ema_caption(strategy_id)}：{entry_reference_label}")
        if self._strategy_uses_big_ema(strategy_id):
            parameter_rows.append(f"EMA大周期：{self._snapshot_int(snapshot, 'big_ema_period') or '-'}")
        if strategy_id == STRATEGY_XZZB_WEEKLY_B_ID:
            parameter_rows.append(
                f"XZZB已收盘同色过滤：{self._snapshot_text(snapshot, 'mtf_filter_bar', '1D')}"
            )
        elif strategy_uses_parameter(strategy_id, "mtf_filter_bar"):
            parameter_rows.append(
                "高周期过滤："
                f"{self._snapshot_text(snapshot, 'mtf_filter_bar')} "
                f"EMA{self._snapshot_text(snapshot, 'mtf_filter_fast_ema_period')} / "
                f"EMA{self._snapshot_text(snapshot, 'mtf_filter_slow_ema_period')}"
            )
        if strategy_uses_parameter(strategy_id, "mtf_reversal_mode"):
            parameter_rows.append(
                "高周期反向处理："
                + _reverse_lookup_label(
                    MTF_REVERSAL_MODE_OPTIONS,
                    self._snapshot_text(snapshot, "mtf_reversal_mode", ""),
                    self._snapshot_text(snapshot, "mtf_reversal_mode"),
                )
            )
        daily_filter_enabled = bool(snapshot.get("daily_filter_enabled", False))
        daily_filter_mode = (self._snapshot_text(snapshot, "daily_filter_mode", "disabled") or "disabled").strip()
        if daily_filter_enabled and daily_filter_mode != "disabled":
            boundary_label = _reverse_lookup_label(
                DAILY_FILTER_BOUNDARY_LABEL_TO_VALUE,
                self._snapshot_text(snapshot, "daily_filter_boundary", "exchange"),
                self._snapshot_text(snapshot, "daily_filter_boundary", "exchange"),
            )
            scope_label = _reverse_lookup_label(
                DAILY_FILTER_SCOPE_LABEL_TO_VALUE,
                self._snapshot_text(snapshot, "daily_filter_scope", "both"),
                self._snapshot_text(snapshot, "daily_filter_scope", "both"),
            )
            if daily_filter_mode == "weak_day":
                parameter_rows.append(f"日线过滤：{boundary_label} / Weak Day / {scope_label}")
            else:
                daily_ma_type = (self._snapshot_text(snapshot, "daily_filter_ma_type", "ema") or "ema").upper()
                daily_period = self._snapshot_text(snapshot, "daily_filter_period", "5")
                parameter_rows.append(
                    f"日线过滤：{boundary_label} / {daily_ma_type}{daily_period} close-vs-MA / {scope_label}"
                )
        if strategy_uses_parameter(strategy_id, "take_profit_mode"):
            parameter_rows.append(f"止盈方式：{take_profit_mode_label}")
        if strategy_uses_parameter(strategy_id, "max_entries_per_trend"):
            parameter_rows.append(
                f"每波最多开仓次数：{self._max_entries_detail_label(max_entries_per_trend)}"
            )
        if strategy_uses_parameter(strategy_id, "reentry_confirmation_enabled"):
            reentry_enabled = bool(snapshot.get("reentry_confirmation_enabled", False))
            if reentry_enabled:
                reentry_ma_type = (self._snapshot_text(snapshot, "reentry_confirmation_ma_type", "ema") or "ema").upper()
                reentry_ma_period = self._snapshot_int(snapshot, "reentry_confirmation_ma_period", 21)
                reentry_min_sequence = self._snapshot_int(snapshot, "reentry_confirmation_min_sequence", 0)
                parameter_rows.append(
                    f"再开仓确认：本波第 {reentry_min_sequence} 次及以后，上一根已收K收盘价需站上 {reentry_ma_type}{reentry_ma_period}"
                )
            else:
                parameter_rows.append("再开仓确认：关闭")
        if strategy_uses_parameter(strategy_id, "startup_chase_window_seconds"):
            parameter_rows.append(
                f"启动追单窗口：{self._startup_chase_window_detail_label(startup_window_seconds)}"
            )
        if supports_startup_chase_current_signal(strategy_id):
            parameter_rows.append(
                f"追当前信号：{self._bool_label(snapshot.get('startup_chase_current_signal', False))}"
            )
        if dynamic_take_profit_enabled:
            parameter_rows.extend(_dynamic_protection_detail_rows())
        if strategy_uses_parameter(strategy_id, "trend_ema_close_exit_after_trigger_r_enabled") and not dynamic_take_profit_enabled:
            parameter_rows.append(
                "nR后跌破趋势EMA平仓："
                + self._bool_label(snapshot.get("trend_ema_close_exit_after_trigger_r_enabled", False))
                + f" / 触发R：{max(int(snapshot.get('trend_ema_close_exit_after_trigger_r', 5) or 5), 1)}"
            )
        if strategy_uses_parameter(strategy_id, "ema55_slope_exit_enabled"):
            parameter_rows.append(
                f"斜率转正平仓：{self._bool_label(snapshot.get('ema55_slope_exit_enabled', True))}"
            )
        parameter_rows.extend(
            [
                f"ATR 周期：{self._snapshot_text(snapshot, 'atr_period')}",
                f"止损 ATR 倍数：{self._snapshot_text(snapshot, 'atr_stop_multiplier')}",
                f"止盈 ATR 倍数：{self._snapshot_text(snapshot, 'atr_take_multiplier')}",
                f"风险金：{self._snapshot_text(snapshot, 'risk_amount')}",
                f"固定数量：{self._snapshot_text(snapshot, 'order_size')}",
                f"下单方向模式：{entry_side_mode_label or '-'}",
                f"止盈止损模式：{tp_sl_mode_label or '-'}",
                f"触发价格类型：{trigger_type_label or '-'}",
                f"自定义触发标的：{self._snapshot_text(snapshot, 'local_tp_sl_inst_id')}",
                f"轮询秒数：{self._snapshot_text(snapshot, 'poll_seconds')}",
            ]
        )
        add_section("当前参数", parameter_rows)

        add_section(
            "策略说明",
            [
                f"策略简介：{summary}",
                f"规则说明：{rule_description}",
                f"参数提示：{parameter_hint}",
            ],
        )
        return "\n".join(lines)

    def _recoverable_strategy_record_from_payload(
        self,
        payload: dict[str, object],
    ) -> RecoverableStrategySessionRecord | None:
        started_at = _parse_datetime_snapshot(payload.get("started_at"))
        if started_at is None:
            return None
        recovery_root_dir = _coerce_log_file_path(payload.get("recovery_root_dir"))
        if recovery_root_dir is None:
            return None
        config_snapshot = payload.get("config_snapshot")
        return RecoverableStrategySessionRecord(
            session_id=str(payload.get("session_id", "")).strip(),
            api_name=str(payload.get("api_name", "")).strip(),
            strategy_id=str(payload.get("strategy_id", "")).strip(),
            strategy_name=str(payload.get("strategy_name", "")).strip(),
            symbol=str(payload.get("symbol", "")).strip(),
            direction_label=str(payload.get("direction_label", "")).strip(),
            run_mode_label=str(payload.get("run_mode_label", "")).strip(),
            started_at=started_at,
            history_record_id=str(payload.get("history_record_id", "")).strip(),
            log_file_path=_coerce_log_file_path(payload.get("log_file_path")),
            recovery_root_dir=recovery_root_dir,
            config_snapshot=dict(config_snapshot) if isinstance(config_snapshot, dict) else {},
            runtime_state=dict(payload.get("runtime_state", {})) if isinstance(payload.get("runtime_state"), dict) else {},
            updated_at=_parse_datetime_snapshot(payload.get("updated_at")),
        )

    @staticmethod
    def _recoverable_strategy_record_payload(record: RecoverableStrategySessionRecord) -> dict[str, object]:
        return {
            "session_id": record.session_id,
            "api_name": record.api_name,
            "strategy_id": record.strategy_id,
            "strategy_name": record.strategy_name,
            "symbol": record.symbol,
            "direction_label": record.direction_label,
            "run_mode_label": record.run_mode_label,
            "started_at": record.started_at.isoformat(timespec="seconds"),
            "history_record_id": record.history_record_id,
            "log_file_path": str(record.log_file_path) if record.log_file_path is not None else "",
            "recovery_root_dir": str(record.recovery_root_dir) if record.recovery_root_dir is not None else "",
            "config_snapshot": dict(record.config_snapshot),
            "runtime_state": dict(record.runtime_state),
            "updated_at": record.updated_at.isoformat(timespec="seconds") if record.updated_at is not None else None,
        }

    def _load_recoverable_strategy_sessions_registry(self) -> None:
        self._recoverable_strategy_sessions = {}

    def _save_recoverable_strategy_sessions_registry(self) -> None:
        return

    def _build_recoverable_strategy_session_record(
        self,
        session: StrategySession,
    ) -> RecoverableStrategySessionRecord | None:
        return None

    def _upsert_recoverable_strategy_session(self, session: StrategySession) -> None:
        return

    def _remove_recoverable_strategy_session(self, session_id: str) -> None:
        self._recoverable_strategy_sessions.pop(session_id, None)

    def _hydrate_recoverable_strategy_sessions(self) -> None:
        return

    def _attempt_auto_restore_recoverable_sessions(self) -> None:
        return

    def recover_selected_session(self) -> None:
        messagebox.showinfo("提示", "旧版恢复接管逻辑已下线。请使用信号观察台或交易员管理台的新流程。")

    def _recover_session(self, session_id: str, *, auto: bool) -> bool:
        if not auto:
            sess = self.sessions.get(session_id)
            pre = sess.log_prefix if sess is not None else f"[{session_id}]"
            self._enqueue_log(f"{pre} 旧版恢复接管逻辑已下线。")
        return False

    @staticmethod
    def _strategy_session_supports_recovery(config: StrategyConfig) -> bool:
        run_mode = str(getattr(config, "run_mode", "") or "").strip().lower()
        return run_mode in {"trade", "signal_only"}

    @staticmethod
    def _uses_durable_strategy_recovery(config: StrategyConfig) -> bool:
        return (
            getattr(config, "strategy_id", "") in {"sar_ef", STRATEGY_XZZB_WEEKLY_B_ID}
            and getattr(config, "run_mode", "") == "trade"
        )

    @staticmethod
    def _strategy_session_supports_position_recovery(config: StrategyConfig) -> bool:
        if UiStrategySessionsMixin._uses_durable_strategy_recovery(config):
            return False
        return (
            str(getattr(config, "run_mode", "") or "").strip().lower() == "trade"
            and str(getattr(config, "tp_sl_mode", "") or "").strip().lower() in {"exchange", "local_trade"}
        )

    def _session_can_auto_migrate_on_close(self, session: StrategySession) -> bool:
        if not session.recovery_supported:
            return False
        trade = session.active_trade
        if trade is None or UiStrategySessionsMixin._uses_durable_strategy_recovery(session.config):
            return True
        if trade.reconciliation_started:
            return False
        return UiStrategySessionsMixin._strategy_session_supports_position_recovery(session.config)

    @staticmethod
    def _parse_strategy_log_observed_at(line: str) -> datetime | None:
        match = re.match(r"^\[(?P<ts>(?:\d{4}-)?\d{2}-\d{2} \d{2}:\d{2}:\d{2})\]", str(line or "").strip())
        if match is None:
            return None
        raw = match.group("ts")
        for fmt in ("%Y-%m-%d %H:%M:%S", "%m-%d %H:%M:%S"):
            try:
                parsed = datetime.strptime(raw, fmt)
            except ValueError:
                continue
            if fmt == "%m-%d %H:%M:%S":
                return parsed.replace(year=datetime.now().year)
            return parsed
        return None

    def _track_session_trade_runtime_with_observed_at(
        self,
        session: StrategySession,
        message: str,
        *,
        observed_at: datetime,
        allow_reconciliation: bool = True,
    ) -> None:
        signal_bar_at = _extract_session_bar_time(message)
        if "挂单已提交到 OKX" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            entry_order_id = _extract_log_field(message, "ordId")
            if entry_order_id:
                trade.entry_order_id = entry_order_id
            return
        if "委托追踪" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            client_order_id = _extract_log_field(message, "clOrdId")
            if client_order_id:
                trade.entry_client_order_id = client_order_id
            return
        if "挂单已成交" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            trade.opened_logged_at = observed_at
            entry_order_id = _extract_log_field(message, "ordId")
            if entry_order_id:
                trade.entry_order_id = entry_order_id
            entry_price = _extract_log_field_decimal(message, "开仓价")
            if entry_price is not None:
                trade.entry_price = entry_price
            size = _extract_log_field_decimal(message, "数量")
            if size is not None:
                trade.size = size
            QuantApp._trader_desk_sync_open_trade_state(self, session)
            return
        if "交易员虚拟止损监控启动" in message:
            trade = session.active_trade
            if trade is None:
                return
            stop_price = _extract_log_field_decimal(message, "策略止损")
            if stop_price is not None:
                if trade.initial_stop_price is None:
                    trade.initial_stop_price = stop_price
                trade.current_stop_price = stop_price
            return
        if "交易员动态止盈保护价已上移" in message:
            trade = session.active_trade
            if trade is None:
                return
            new_stop = _extract_log_field_decimal(message, "新保护价") or _extract_log_field_decimal(message, "保护价")
            if new_stop is not None:
                trade.current_stop_price = new_stop
            return
        if "交易员虚拟止损已触发（不平仓）" in message:
            trade = session.active_trade
            if trade is None:
                return
            stop_price = _extract_log_field_decimal(message, "策略止损")
            if stop_price is not None:
                trade.current_stop_price = stop_price
            return
        if "初始 OKX 止损已提交" in message or "初始 OKX 止损已补挂" in message:
            trade = session.active_trade
            if trade is None:
                return
            algo_cl_ord_id = _extract_log_field(message, "algoClOrdId")
            if algo_cl_ord_id:
                trade.protective_algo_cl_ord_id = algo_cl_ord_id
            stop_price = _extract_log_field_decimal(message, "止损")
            if stop_price is not None:
                if trade.initial_stop_price is None:
                    trade.initial_stop_price = stop_price
                trade.current_stop_price = stop_price
            return
        if "OKX 动态止损已上移" in message:
            trade = session.active_trade
            if trade is None:
                return
            new_stop = _extract_log_field_decimal(message, "新止损") or _extract_log_field_decimal(message, "止损")
            if new_stop is not None:
                trade.current_stop_price = new_stop
            return
        if (
            "本轮持仓已结束，继续监控下一次信号。" in message
            or "仓位关闭已确认" in message
            or "人工平仓已确认" in message
        ):
            trade = session.active_trade
            if trade is None or trade.reconciliation_started:
                return
            trade.reconciliation_started = True
            self._start_session_trade_reconciliation(session, trade)

    def _track_session_trade_runtime(self, session: StrategySession, message: str) -> None:
        self._track_session_trade_runtime_with_observed_at(
            session,
            message,
            observed_at=datetime.now(),
        )

    def _start_session_trade_reconciliation(
        self,
        session: StrategySession,
        trade: StrategyTradeRuntimeState,
    ) -> None:
        credentials = self._credentials_for_profile_or_none(session.api_name)
        if credentials is None:
            self._log_session_message(
                session,
                "检测到仓位已关闭，但未找到该会话对应的 API 凭证，无法自动归因与结算。",
            )
            if session.active_trade is not None and session.active_trade.round_id == trade.round_id:
                session.active_trade.reconciliation_started = False
            self._publish_session_trade_settlement_result(session.session_id, trade.round_id, success=False)
            return
        self._log_session_message(
            session,
            f"检测到仓位已关闭，开始归因 | 最近保护单={trade.protective_algo_cl_ord_id or '-'}",
        )
        trade_snapshot = StrategyTradeRuntimeState(
            round_id=trade.round_id,
            signal_bar_at=trade.signal_bar_at,
            opened_logged_at=trade.opened_logged_at,
            closed_logged_at=trade.closed_logged_at,
            entry_order_id=trade.entry_order_id,
            entry_client_order_id=trade.entry_client_order_id,
            exit_order_id=trade.exit_order_id,
            entry_price=trade.entry_price,
            exit_price=trade.exit_price,
            size=trade.size,
            exit_size=trade.exit_size,
            protective_algo_id=trade.protective_algo_id,
            protective_algo_cl_ord_id=trade.protective_algo_cl_ord_id,
            initial_stop_price=trade.initial_stop_price,
            current_stop_price=trade.current_stop_price,
            close_reason_hint=trade.close_reason_hint,
            reconciliation_started=True,
        )
        threading.Thread(
            target=self._reconcile_session_trade_worker,
            args=(session.session_id, trade_snapshot, credentials),
            daemon=True,
        ).start()

    def _restore_session_trade_runtime_from_log(self, session: StrategySession) -> StrategyTradeRuntimeState | None:
        log_path = _coerce_log_file_path(session.log_file_path)
        if log_path is None or not log_path.exists() or not log_path.is_file():
            return session.active_trade
        try:
            lines = log_path.read_text(encoding="utf-8").splitlines()
        except Exception as exc:
            self._enqueue_log(f"{session.log_prefix} 读取独立日志失败：{exc}")
            return session.active_trade
        self._clear_session_manual_management_state(session)
        session.active_trade = None
        session.runtime_state = {}
        for line in lines:
            text = str(line or "").strip()
            if not text:
                continue
            observed_at = self._parse_strategy_log_observed_at(text) or session.started_at or datetime.now()
            self._track_session_trade_runtime_with_observed_at(
                session,
                text,
                observed_at=observed_at,
                allow_reconciliation=False,
            )
        return session.active_trade

    @staticmethod
    def _recoverable_position_direction(position: OkxPosition) -> Literal["long", "short"] | None:
        pos_side = str(position.pos_side or "").strip().lower()
        if pos_side == "long":
            return "long"
        if pos_side == "short":
            return "short"
        if position.position > 0:
            return "long"
        if position.position < 0:
            return "short"
        return None

    def _load_recoverable_live_positions(
        self,
        credentials: Credentials,
        config: StrategyConfig,
        *,
        inst_type: str,
    ) -> list[OkxPosition]:
        try:
            return self.client.get_positions(credentials, environment=config.environment, inst_type=inst_type)
        except Exception as exc:
            message = str(exc)
            if "50101" not in message or "current environment" not in message:
                raise
            alternate = "live" if config.environment == "demo" else "demo"
            return self.client.get_positions(credentials, environment=alternate, inst_type=inst_type)

    @staticmethod
    def _recoverable_protective_order_direction(order: OkxTradeOrderItem) -> Literal["long", "short"] | None:
        pos_side = str(order.pos_side or "").strip().lower()
        if pos_side == "long":
            return "long"
        if pos_side == "short":
            return "short"
        side = str(order.side or order.actual_side or "").strip().lower()
        if side == "sell":
            return "long"
        if side == "buy":
            return "short"
        return None

    def _load_recoverable_pending_orders(
        self,
        credentials: Credentials,
        config: StrategyConfig,
        *,
        inst_type: str,
    ) -> list[OkxTradeOrderItem]:
        try:
            return self.client.get_pending_orders(
                credentials,
                environment=config.environment,
                inst_types=(inst_type,),
                limit=200,
            )
        except Exception as exc:
            message = str(exc)
            if "50101" not in message or "current environment" not in message:
                raise
            alternate = "live" if config.environment == "demo" else "demo"
            return self.client.get_pending_orders(
                credentials,
                environment=alternate,
                inst_types=(inst_type,),
                limit=200,
            )

    def _find_recoverable_protective_order(
        self,
        credentials: Credentials,
        session: StrategySession,
        *,
        inst_type: str,
        inst_id: str,
        direction: Literal["long", "short"],
    ) -> OkxTradeOrderItem | None:
        try:
            pending_orders = self._load_recoverable_pending_orders(
                credentials,
                session.config,
                inst_type=inst_type,
            )
        except Exception:
            return None
        candidates = []
        for item in pending_orders:
            if str(item.inst_id or "").strip().upper() != inst_id:
                continue
            if (str(item.source_kind or "").strip().lower() != "algo"):
                continue
            if (item.stop_loss_trigger_price or item.trigger_price) is None:
                continue
            if not ((item.algo_id or "").strip() or (item.algo_client_order_id or "").strip()):
                continue
            item_direction = self._recoverable_protective_order_direction(item)
            if item_direction is not None and item_direction != direction:
                continue
            candidates.append(item)
        if not candidates:
            return None
        candidates.sort(key=lambda item: item.update_time or item.created_time or 0, reverse=True)
        return candidates[0]

    def _select_recoverable_live_position(
        self,
        session: StrategySession,
        positions: list[OkxPosition],
    ) -> OkxPosition | None:
        trade_inst_id = (session.config.trade_inst_id or session.config.inst_id or "").strip().upper()
        candidates = [
            item
            for item in positions
            if item.inst_id.strip().upper() == trade_inst_id
            and (item.avail_position if item.avail_position not in {None, Decimal("0")} else item.position) != 0
        ]
        if not candidates:
            return None
        strategy_id = str(session.strategy_id or "").strip()
        try:
            preferred_direction = strategy_preferred_direction(strategy_id, session.config.signal_mode)
        except KeyError:
            preferred_direction = None
        if preferred_direction is not None:
            directional = [item for item in candidates if self._recoverable_position_direction(item) == preferred_direction]
            if not directional:
                return None
            candidates = directional
        if len(candidates) == 1:
            return candidates[0]
        candidates.sort(
            key=lambda item: abs(item.avail_position if item.avail_position not in {None, Decimal("0")} else item.position),
            reverse=True,
        )
        return candidates[0] if candidates else None

    def _load_recoverable_strategy_sessions_registry(self) -> None:
        self._recoverable_strategy_sessions = {}
        try:
            snapshot = load_recoverable_strategy_sessions_snapshot()
        except Exception as exc:
            self._enqueue_log(f"加载可恢复策略注册表失败：{exc}")
            return
        for payload in snapshot.get("sessions", []):
            if not isinstance(payload, dict):
                continue
            record = self._recoverable_strategy_record_from_payload(payload)
            if record is None or not record.session_id:
                continue
            self._recoverable_strategy_sessions[record.session_id] = record

    def _save_recoverable_strategy_sessions_registry(self) -> None:
        try:
            save_recoverable_strategy_sessions_snapshot(
                [self._recoverable_strategy_record_payload(record) for record in self._recoverable_strategy_sessions.values()]
            )
        except Exception as exc:
            self._enqueue_log(f"保存可恢复策略注册表失败：{exc}")

    def _build_recoverable_strategy_session_record(
        self,
        session: StrategySession,
    ) -> RecoverableStrategySessionRecord | None:
        if not session.recovery_supported:
            return None
        recovery_root_dir = _coerce_log_file_path(session.recovery_root_dir) or (
            session.log_file_path.parent if session.log_file_path is not None else None
        )
        if recovery_root_dir is None:
            return None
        return RecoverableStrategySessionRecord(
            session_id=session.session_id,
            api_name=session.api_name,
            strategy_id=session.strategy_id,
            strategy_name=session.strategy_name,
            symbol=session.symbol,
            direction_label=session.direction_label,
            run_mode_label=session.run_mode_label,
            started_at=session.started_at,
            history_record_id=session.history_record_id or "",
            log_file_path=_coerce_log_file_path(session.log_file_path),
            recovery_root_dir=recovery_root_dir,
            config_snapshot=_serialize_strategy_config_snapshot(session.config),
            runtime_state=dict(getattr(session, "runtime_state", {}) or {}),
            updated_at=datetime.now(),
        )

    def _upsert_recoverable_strategy_session(self, session: StrategySession) -> None:
        record = self._build_recoverable_strategy_session_record(session)
        if record is None:
            return
        self._recoverable_strategy_sessions[record.session_id] = record
        self._save_recoverable_strategy_sessions_registry()

    def _remove_recoverable_strategy_session(self, session_id: str) -> None:
        if self._recoverable_strategy_sessions.pop(session_id, None) is not None:
            self._save_recoverable_strategy_sessions_registry()

    def _hydrate_recoverable_strategy_sessions(self) -> None:
        for record in list(self._recoverable_strategy_sessions.values()):
            if record.session_id in self.sessions:
                continue
            history_record = getattr(self, "_strategy_history_by_id", {}).get(record.history_record_id)
            history_ended_reason = str(
                getattr(history_record, "ended_reason", "") or ""
            ) if history_record is not None else ""
            if UiStrategySessionsMixin._durable_stop_is_terminal_precondition(history_ended_reason):
                self._remove_recoverable_strategy_session(record.session_id)
                if history_record is not None:
                    history_record.status = "已停止"
                    history_record.stopped_at = history_record.stopped_at or record.updated_at or datetime.now()
                    self._upsert_strategy_history_record(history_record)
                continue
            # Let the execution code recheck stops from older releases that could
            # not verify orders or recover BNB ownership automatically.
            recheck_legacy_orders = (
                record.strategy_id == STRATEGY_XZZB_WEEKLY_B_ID
                and history_ended_reason in {
                    "XZZB B 无法确认标的无其他委托，禁止操作",
                    "BNB XZZB 历史持仓不再自动恢复；交易所当前仍有持仓，策略未接管、未下单，请人工核查后再启动",
                }
            )
            config = _deserialize_strategy_config_snapshot(record.config_snapshot)
            if config is None:
                continue
            try:
                definition = get_strategy_definition(record.strategy_id)
            except Exception:
                continue
            session_strategy_name = UiStrategySessionsMixin._strategy_session_display_name(definition, config)
            notifier = self._build_notifier(config, record.api_name)
            session_notifier = self._build_session_notifier(config, record.session_id, record.api_name)
            session_symbol = record.symbol or self._format_strategy_symbol_display(config.inst_id, config.trade_inst_id)
            engine = self._create_session_engine(
                strategy_id=record.strategy_id,
                strategy_name=session_strategy_name,
                session_id=record.session_id,
                symbol=session_symbol,
                api_name=record.api_name,
                log_file_path=record.log_file_path,
                notifier=session_notifier,
                direction_label=record.direction_label or definition.default_signal_label,
                run_mode_label=record.run_mode_label or _reverse_lookup_label(RUN_MODE_OPTIONS, config.run_mode, ""),
            )
            manual_check = (
                not recheck_legacy_orders
                and UiStrategySessionsMixin._uses_durable_strategy_recovery(config)
                and UiStrategySessionsMixin._durable_stop_needs_manual_check(history_ended_reason)
            )
            ended_reason = "应用关闭后待恢复接管"
            if recheck_legacy_orders:
                ended_reason = "升级后重新核验 XZZB 委托与持仓归属"
            elif manual_check:
                ended_reason = history_ended_reason
            auto_paused = bool(
                history_record is not None
                and "行情条件不满足" in history_ended_reason
            )
            session = StrategySession(
                session_id=record.session_id,
                api_name=record.api_name,
                strategy_id=record.strategy_id,
                strategy_name=session_strategy_name,
                symbol=session_symbol,
                direction_label=record.direction_label or definition.default_signal_label,
                run_mode_label=record.run_mode_label or _reverse_lookup_label(RUN_MODE_OPTIONS, config.run_mode, ""),
                engine=engine,
                config=config,
                started_at=record.started_at,
                status="待恢复",
                history_record_id=record.history_record_id or None,
                stopped_at=record.updated_at or record.started_at,
                ended_reason=ended_reason,
                log_file_path=record.log_file_path,
                runtime_status="待人工核对" if manual_check else "待恢复",
                recovery_root_dir=record.recovery_root_dir,
                recovery_supported=self._strategy_session_supports_recovery(config),
                runtime_state=dict(record.runtime_state),
                strategy_group_id=(
                    getattr(
                        getattr(self, "_strategy_history_by_id", {}).get(record.history_record_id),
                        "strategy_group_id",
                        "",
                    )
                    if getattr(self, "_strategy_history_by_id", {}).get(record.history_record_id) is not None
                    else build_strategy_group_id(
                        api_name=record.api_name,
                        strategy_id=record.strategy_id,
                        strategy_name=session_strategy_name,
                        symbol=session_symbol,
                        direction_label=record.direction_label or definition.default_signal_label,
                        run_mode_label=record.run_mode_label or _reverse_lookup_label(RUN_MODE_OPTIONS, config.run_mode, ""),
                        config_snapshot=record.config_snapshot,
                    )
                ),
                market_condition_paused=auto_paused,
            )
            self.sessions[record.session_id] = session
            set_notifier_logger = getattr(session_notifier, "set_logger", None)
            if callable(set_notifier_logger):
                set_notifier_logger(self._session_email_logger(session))
            self._update_session_counter_from_session_id(record.session_id)
            self._refresh_session_financials_from_trade_ledger(session)

    def _attempt_auto_restore_recoverable_sessions(self) -> None:
        sessions = getattr(self, "sessions", {})
        session_ids = [
            sid for sid in self._recoverable_strategy_sessions
            if not UiStrategySessionsMixin._durable_recovery_needs_manual_check(
                sessions.get(sid)
            )
        ]
        if not session_ids:
            return
        root = getattr(self, "root", None)
        if root is None or not hasattr(root, "after"):
            UiStrategySessionsMixin._run_auto_restore_batch_sync(self, session_ids)
            return
        if getattr(self, "_auto_restore_batch_pending", None):
            return
        self._auto_restore_batch_session_ids = session_ids
        self._auto_restore_batch_pending = set(session_ids)
        self._auto_restore_probe_cache = {}
        for session_id in session_ids:
            self._dispatch_auto_restore_probe(session_id)

    def _retry_pending_strategy_recovery(self) -> None:
        """Retry failed recovery without restarting intentionally paused sessions."""
        now = time.monotonic()
        if now < getattr(self, "_next_recovery_retry_at", 0.0):
            return
        self._next_recovery_retry_at = now + 60.0
        if getattr(self, "_auto_restore_batch_pending", None):
            return
        pending = {
            sid for sid in self._recoverable_strategy_sessions
            if (session := self.sessions.get(sid)) is not None
            and session.status == "待恢复"
            and not session.engine.is_running
            and not session.stop_cleanup_in_progress
            and not session.market_condition_paused
            and "用户暂停" not in str(session.ended_reason or "")
            and not UiStrategySessionsMixin._durable_recovery_needs_manual_check(session)
        }
        if pending:
            self._auto_restore_batch_session_ids = list(pending)
            self._auto_restore_batch_pending = set(pending)
            self._auto_restore_probe_cache = {}
            for sid in pending:
                self._dispatch_auto_restore_probe(sid)

    @staticmethod
    def _durable_stop_needs_manual_check(reason: str) -> bool:
        return any(marker in reason for marker in (
            "禁止操作",
            "禁止接管",
            "未归属",
            "持仓与记录不一致",
            "已记录成交不一致",
            "已记录持仓不一致",
            "保证金模式发生变化",
            "创建时间与策略成交时间不符",
            "无法确认持仓归属",
            "委托尚未确认终态",
            "订单尚未终结",
            "查询订单不存在",
            "保留意图等待",
            "需先核清",
            "需人工核查",
            "请人工核查",
            "请核对",
            "状态版本无效",
            "已有实盘策略运行",
            "已有 SAR 策略运行",
            "Instrument ID、Instrument ID code 或 Spread ID 不存在",
            "Instrument ID, Instrument ID code, or Spread ID doesn't exist",
            "Instrument ID, Instrument ID code or Spread ID does not exist",
            "未找到可交易标的",
            "合约在当前环境不可用",
            "WinError 5",
        ))

    @staticmethod
    def _durable_stop_is_terminal_precondition(reason: str) -> bool:
        return any(marker in reason for marker in (
            "XZZB B 需要交易所净持仓模式",
            "XZZB B 实盘仅支持净持仓模式",
        ))

    @staticmethod
    def _durable_recovery_needs_manual_check(session) -> bool:
        return (
            session is not None
            and UiStrategySessionsMixin._uses_durable_strategy_recovery(getattr(session, "config", None))
            and UiStrategySessionsMixin._durable_stop_needs_manual_check(str(getattr(session, "ended_reason", "") or ""))
        )

    def _mark_durable_strategy_run_failure(self, session: StrategySession) -> bool:
        if not UiStrategySessionsMixin._uses_durable_strategy_recovery(session.config):
            return False
        reason = getattr(session.engine, "last_run_error", "")
        if not isinstance(reason, str) or not reason:
            return False
        if UiStrategySessionsMixin._durable_stop_is_terminal_precondition(reason):
            session.status = "已停止"
            session.runtime_status = "已停止"
            session.stopped_at = session.stopped_at or datetime.now()
            session.ended_reason = reason
            self._remove_recoverable_strategy_session(session.session_id)
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, f"策略已停止：{reason}。修改账户持仓模式后，请重新启动策略。")
            return True
        session.status = "待恢复"
        session.runtime_status = (
            "待人工核对" if UiStrategySessionsMixin._durable_stop_needs_manual_check(reason) else "待恢复"
        )
        session.stopped_at = session.stopped_at or datetime.now()
        session.ended_reason = reason
        self._upsert_recoverable_strategy_session(session)
        return True

    def _run_auto_restore_batch_sync(self, session_ids: list[str]) -> None:
        for session_id in session_ids:
            self._recover_session(session_id, auto=True)
        UiStrategySessionsMixin._log_auto_restore_summary(self, session_ids)

    def _dispatch_auto_restore_probe(self, session_id: str) -> None:
        def _worker() -> None:
            probe_result = self._probe_recoverable_session_for_auto_restore(session_id)
            root = getattr(self, "root", None)
            if root is None or not hasattr(root, "after"):
                return
            try:
                root.after(
                    0,
                    lambda sid=session_id, result=probe_result: self._apply_auto_restore_probe_result(sid, result),
                )
            except Exception:
                pending = getattr(self, "_auto_restore_batch_pending", None)
                if isinstance(pending, set):
                    pending.discard(session_id)

        threading.Thread(
            target=_worker,
            name=f"okx-auto-restore-probe-{session_id.lower()}",
            daemon=True,
        ).start()

    def _probe_recoverable_session_for_auto_restore(self, session_id: str) -> dict[str, object]:
        session = self.sessions.get(session_id)
        if session is None:
            return {"ready": False, "reason": "会话不存在"}
        if session.engine.is_running:
            return {"ready": False, "reason": "会话已在运行中"}
        if not session.recovery_supported:
            return {"ready": False, "reason": "当前模式不支持恢复接管"}
        record = self._recoverable_strategy_sessions.get(session_id)
        credentials = self._credentials_for_profile_or_none(session.api_name or (record.api_name if record is not None else ""))
        if credentials is None:
            return {"ready": False, "reason": "未找到对应的 API 凭证"}
        trade_inst_id = (session.config.trade_inst_id or session.config.inst_id or session.symbol).strip().upper()
        if not trade_inst_id:
            return {"ready": False, "reason": "缺少交易标的"}
        if UiStrategySessionsMixin._uses_durable_strategy_recovery(session.config):
            return {
                "ready": True,
                "credentials": credentials,
                "trade_inst_id": trade_inst_id,
                "inst_type": "SWAP",
                "supports_position_recovery": False,
            }
        try:
            inst_type = infer_inst_type(trade_inst_id)
            positions = self._load_recoverable_live_positions(credentials, session.config, inst_type=inst_type)
            live_position = self._select_recoverable_live_position(session, positions)
            trade = self._restore_session_trade_runtime_from_log(session) or session.active_trade
            supports_position_recovery = UiStrategySessionsMixin._strategy_session_supports_position_recovery(session.config)
            probe: dict[str, object] = {
                "ready": True,
                "credentials": credentials,
                "trade_inst_id": trade_inst_id,
                "inst_type": inst_type,
                "positions": positions,
                "live_position": live_position,
                "trade": trade,
                "supports_position_recovery": supports_position_recovery,
            }
            can_recover_pending_entry = (
                supports_position_recovery
                and UiStrategySessionsMixin._session_trade_can_recover_pending_entry(trade)
            )
            if can_recover_pending_entry:
                pending_status = session.engine._get_order_with_retry(
                    credentials,
                    session.config,
                    inst_id=trade_inst_id,
                    ord_id=(trade.entry_order_id or "").strip() or None,
                    cl_ord_id=(trade.entry_client_order_id or "").strip() or None,
                )
                probe["pending_status_checked"] = True
                probe["pending_status"] = pending_status
                pending_state = str(getattr(pending_status, "state", "") or "").strip().lower()
                if pending_state == "filled":
                    positions = self._load_recoverable_live_positions(
                        credentials,
                        session.config,
                        inst_type=inst_type,
                    )
                    live_position = self._select_recoverable_live_position(session, positions)
                    probe["positions"] = positions
                    probe["live_position"] = live_position
                elif pending_state == "live":
                    probe["prefer_pending_recovery"] = True
                    probe["trade_instrument_checked"] = True
                    probe["trade_instrument"] = session.engine._get_instrument_with_retry(trade_inst_id)
                    return probe
                elif live_position is not None:
                    return {
                        "ready": False,
                        "reason": UiStrategySessionsMixin._reject_unmatched_live_position_reason(pending_state),
                    }
            if live_position is None:
                return probe
            if supports_position_recovery:
                direction = self._recoverable_position_direction(live_position)
                probe["direction"] = direction
                probe["trade_instrument_checked"] = True
                probe["trade_instrument"] = session.engine._get_instrument_with_retry(trade_inst_id)
                if str(session.config.take_profit_mode or "").strip().lower() == "dynamic" and direction is not None:
                    probe["protective_order_checked"] = True
                    probe["protective_order"] = self._find_recoverable_protective_order(
                        credentials,
                        session,
                        inst_type=inst_type,
                        inst_id=trade_inst_id,
                        direction=direction,
                    )
            return probe
        except Exception as exc:
            return {"ready": False, "reason": f"自动恢复探测失败：{exc}"}

    def _apply_auto_restore_probe_result(self, session_id: str, probe_result: dict[str, object]) -> None:
        try:
            sessions = getattr(self, "sessions", {})
            if UiStrategySessionsMixin._durable_recovery_needs_manual_check(sessions.get(session_id)):
                return
            if probe_result.get("ready"):
                cache = getattr(self, "_auto_restore_probe_cache", None)
                if not isinstance(cache, dict):
                    cache = {}
                    self._auto_restore_probe_cache = cache
                cache[session_id] = probe_result
                self._recover_session(session_id, auto=True)
            else:
                reason = str(probe_result.get("reason") or "").strip()
                session = self.sessions.get(session_id)
                if session is not None and reason:
                    session.ended_reason = reason
                    if session.status not in {"待恢复", "恢复中"}:
                        session.status = "待恢复"
                    if session.runtime_status not in {"待恢复", "恢复中"}:
                        session.runtime_status = "待恢复"
                    if session.stopped_at is None:
                        session.stopped_at = datetime.now()
                    self._upsert_session_row(session)
                    self._sync_strategy_history_from_session(session)
                    self._log_session_message(session, reason)
        finally:
            pending = getattr(self, "_auto_restore_batch_pending", None)
            if not isinstance(pending, set):
                return
            pending.discard(session_id)
            if pending:
                return
            batch_session_ids = list(getattr(self, "_auto_restore_batch_session_ids", []))
            self._auto_restore_batch_pending = set()
            self._auto_restore_batch_session_ids = []
            UiStrategySessionsMixin._log_auto_restore_summary(self, batch_session_ids)

    def _log_auto_restore_summary(self, session_ids: list[str]) -> None:
        started_running: list[str] = []
        started_restoring: list[str] = []
        still_pending: list[str] = []
        stopped: list[str] = []
        for session_id in session_ids:
            session = self.sessions.get(session_id)
            label = self._auto_restore_summary_label(session_id)
            if session is None:
                stopped.append(label)
                continue
            if session.engine.is_running or session.status == "运行中":
                if session.status == "恢复中":
                    started_restoring.append(label)
                else:
                    started_running.append(label)
            elif session.status == "恢复中":
                started_restoring.append(label)
            elif session.status == "待恢复":
                still_pending.append(label)
            else:
                stopped.append(label)
        summary_parts: list[str] = []
        if started_running:
            summary_parts.append(f"已切回运行 {len(started_running)} 条：{', '.join(started_running)}")
        if started_restoring:
            summary_parts.append(f"仍在恢复中 {len(started_restoring)} 条：{', '.join(started_restoring)}")
        if still_pending:
            summary_parts.append(f"仍待恢复 {len(still_pending)} 条：{', '.join(still_pending)}")
        if stopped:
            summary_parts.append(f"未迁移成功 {len(stopped)} 条：{', '.join(stopped)}")
        if summary_parts:
            self._enqueue_log("程序升级后自动迁移结果：" + "；".join(summary_parts))

    def _auto_restore_summary_label(self, session_id: str) -> str:
        session = self.sessions.get(session_id)
        if session is None:
            return session_id
        symbol = str(getattr(session, "symbol", "") or "").strip()
        if symbol:
            return f"{session_id}({symbol})"
        return session_id

    @staticmethod
    def _session_trade_can_recover_pending_entry(trade: StrategyTradeRuntimeState | None) -> bool:
        if trade is None or trade.opened_logged_at is not None:
            return False
        pending_signal = str(trade.pending_signal or "").strip().lower()
        pending_side = str(trade.pending_side or "").strip().lower()
        return (
            bool((trade.entry_order_id or "").strip() or (trade.entry_client_order_id or "").strip())
            and trade.pending_entry_reference is not None
            and trade.pending_stop_price is not None
            and trade.size is not None
            and pending_signal in {"long", "short"}
            and pending_side in {"buy", "sell"}
        )

    @staticmethod
    def _update_session_continuity_state(
        session: StrategySession,
        message: str,
        *,
        observed_at: datetime,
    ) -> None:
        """Track the minimum wave state needed for a safe upgrade resume."""
        text = str(message or "")
        state = getattr(session, "runtime_state", None)
        if not isinstance(state, dict):
            state = {}
            session.runtime_state = state

        def mark_updated() -> None:
            state["schema"] = 1
            state["updated_at"] = observed_at.isoformat(timespec="seconds")

        wave_start = re.search(r"第\s*(\d+)\s*波趋势开始\s*\|\s*方向=(LONG|SHORT)", text, re.IGNORECASE)
        if wave_start:
            state.update(
                {
                    "wave_index": int(wave_start.group(1)),
                    "wave_signal": wave_start.group(2).lower(),
                    "entries_in_wave": 0,
                    "entries_known": True,
                    "pending_entry_sequence": 0,
                    "continuity_ready": True,
                }
            )
            mark_updated()
            return

        pending = re.search(
            r"第\s*(\d+)\s*波\s*\|\s*本波第\s*(\d+)\s*次(?:委托|信号)",
            text,
            re.IGNORECASE,
        )
        if pending:
            direction_match = re.search(r"(?:方向|信号方向)\s*=\s*(LONG|SHORT)", text, re.IGNORECASE)
            normalized_direction = direction_match.group(1).strip().lower() if direction_match else ""
            if normalized_direction in {"long", "short"}:
                state["wave_signal"] = normalized_direction
            state["wave_index"] = int(pending.group(1))
            sequence = int(pending.group(2))
            state["entries_in_wave"] = max(int(state.get("entries_in_wave", 0) or 0), sequence - 1)
            state["entries_known"] = True
            state["pending_entry_sequence"] = sequence
            state["continuity_ready"] = bool(state.get("wave_signal"))
            mark_updated()

        capped = re.search(
            r"第\s*(\d+)\s*波趋势(?:开仓次数|信号次数)已达上限.*?上限=(\d+)",
            text,
            re.IGNORECASE,
        )
        if capped:
            state["wave_index"] = int(capped.group(1))
            state["entries_in_wave"] = int(capped.group(2))
            state["entries_known"] = True
            state["pending_entry_sequence"] = 0
            state["continuity_ready"] = bool(state.get("wave_signal"))
            mark_updated()

        if "挂单已成交" in text or "恢复中的挂单已成交" in text or "本地下单成交" in text:
            pending_sequence = int(state.get("pending_entry_sequence", 0) or 0)
            if pending_sequence > 0:
                state["entries_in_wave"] = max(
                    int(state.get("entries_in_wave", 0) or 0),
                    pending_sequence,
                )
                state["pending_entry_sequence"] = 0
                state["entries_known"] = True
                state["continuity_ready"] = bool(state.get("wave_signal"))
                mark_updated()

        if "启动默认不追老信号" in text or "启动追单窗口已过期，当前不追单" in text:
            direction_match = re.search(r"(?:方向|信号方向)\s*=\s*(LONG|SHORT)", text, re.IGNORECASE)
            normalized_direction = direction_match.group(1).strip().lower() if direction_match else ""
            if normalized_direction in {"long", "short"}:
                state["wave_signal"] = normalized_direction
            state["entries_known"] = False
            state["continuity_ready"] = False
            state["pending_entry_sequence"] = 0
            mark_updated()

        no_signal_markers = (
            "当前无法生成动态开仓价",
            "当前无动态委托信号",
            "当前无开空信号",
            "当前无开多信号",
        )
        if any(marker in text for marker in no_signal_markers):
            state["wave_signal"] = ""
            state["entries_in_wave"] = 0
            state["entries_known"] = True
            state["pending_entry_sequence"] = 0
            state["continuity_ready"] = False
            mark_updated()

    @staticmethod
    def _pending_order_state_label(pending_state: str) -> str:
        normalized = str(pending_state or "").strip().lower()
        mapping = {
            "live": "未成交",
            "filled": "已成交",
            "partially_filled": "部分成交",
            "partially-filled": "部分成交",
            "canceled": "已撤单",
            "cancelled": "已撤单",
        }
        return mapping.get(normalized, normalized or "未知")

    @staticmethod
    def _reject_unmatched_live_position_reason(pending_state: str) -> str:
        state_label = UiStrategySessionsMixin._pending_order_state_label(pending_state)
        return (
            "拒绝接管现有持仓：检测到同标的同方向仓位，"
            f"但当前会话暂无开仓成交记录，且本会话挂单状态为{state_label}。"
        )

    @staticmethod
    def _recovery_runtime_status_label(mode: str) -> str:
        normalized = str(mode or "").strip().lower()
        mapping = {
            "signal": "恢复信号监听中",
            "pending": "恢复挂单接管中",
            "position": "恢复持仓接管中",
            "managed_position": "恢复托管持仓中",
        }
        return mapping.get(normalized, "恢复中")

    @staticmethod
    def _recovery_main_loop_config(session):
        """Use the persisted wave state when it is known; stay conservative otherwise."""
        runtime_state = dict(getattr(session, "runtime_state", {}) or {})
        if bool(runtime_state.get("continuity_ready")):
            return session.config
        return replace(
            session.config,
            startup_chase_current_signal=False,
        )

    def _restart_recoverable_signal_monitoring(self, session: StrategySession, credentials: Credentials) -> bool:
        previous_trade = session.active_trade
        if (
            previous_trade is not None
            and previous_trade.signal_bar_at is not None
            and is_ema55_slope_short_strategy(session.config.strategy_id)
        ):
            session.engine._mark_ema55_slope_same_bar_reentry_block(
                credentials,
                session.config,
                candle_ts=int(previous_trade.signal_bar_at.timestamp() * 1000),
            )

        def _mark_recovery_back_to_running(status_note: str) -> None:
            session.status = "运行中"
            session.runtime_status = "等待信号"
            session.pause_after_cleanup = False
            session.market_condition_paused = False
            session.stopped_at = None
            session.ended_reason = ""
            session.active_trade = None
            self._remove_recoverable_strategy_session(session.session_id)
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, status_note)

        def _run_signal_recovery() -> None:
            entered_main_loop = False
            try:
                session.engine._logger("未检测到现有 OKX 仓位或挂单，恢复为信号监听。")
                self.root.after(
                    0,
                    lambda: _mark_recovery_back_to_running("恢复信号监听已完成，继续监控下一次信号。"),
                )
                entered_main_loop = True
                session.engine._run(credentials, self._recovery_main_loop_config(session))
            except Exception as exc:
                session.engine._notify_error(session.config, str(exc))
                session.engine._logger(f"策略停止，原因：{exc}")
            finally:
                if not entered_main_loop or session.engine._stop_event.is_set():
                    session.engine._stop_event.set()

        session.active_trade = None
        session.status = "恢复中"
        session.runtime_status = UiStrategySessionsMixin._recovery_runtime_status_label("signal")
        session.stopped_at = None
        session.ended_reason = "恢复中"
        self._upsert_recoverable_strategy_session(session)
        self._upsert_session_row(session)
        self._sync_strategy_history_from_session(session)
        try:
            set_recovery_state = getattr(session.engine, "set_recovery_runtime_state", None)
            if callable(set_recovery_state):
                set_recovery_state(session.runtime_state)
            if not bool((session.runtime_state or {}).get("continuity_ready")):
                session.engine._logger(
                    "升级连续状态不可用，已采用保守恢复：不追当前老信号；"
                    "如需接当前波段，请确认空仓且无挂单后手动停止并重新启动并选择追当前信号。"
                )
            session.engine.start_custom(
                _run_signal_recovery,
                thread_name=f"okx-{session.config.strategy_id}-recover-signal",
            )
        except Exception as exc:
            session.status = "待恢复"
            session.runtime_status = "待恢复"
            session.stopped_at = datetime.now()
            session.ended_reason = "恢复启动失败"
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            self._enqueue_log(f"{session.log_prefix} 恢复信号监听启动失败：{exc}")
            return False
        return True

    def _restart_durable_strategy(self, session: StrategySession, credentials: Credentials) -> bool:
        """Resume through the strategy's own persisted order and position reconciliation."""
        if session.engine.is_running:
            return True

        previous_reason = session.ended_reason
        session.status = "恢复中"
        session.runtime_status = "恢复中"
        session.stopped_at = None
        session.ended_reason = "恢复中"
        self._upsert_recoverable_strategy_session(session)
        self._upsert_session_row(session)
        self._sync_strategy_history_from_session(session)
        try:
            session.engine.start(credentials, session.config)
        except Exception as exc:
            session.status = "待恢复"
            manual_check = UiStrategySessionsMixin._durable_stop_needs_manual_check(previous_reason or "")
            session.runtime_status = "待人工核对" if manual_check else "待恢复"
            session.stopped_at = datetime.now()
            session.ended_reason = previous_reason if manual_check else "恢复启动失败"
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            self._enqueue_log(f"{session.log_prefix} 策略恢复启动失败：{exc}")
            return False
        session.pause_after_cleanup = False
        session.market_condition_paused = False
        self._log_session_message(session, "已提交专属恢复请求，持仓与挂单由策略的订单记录核验。")
        return True

    def recover_selected_session(self) -> None:
        session = self._selected_session()
        if session is None:
            messagebox.showinfo("提示", "请先在右侧选择一条待恢复或已暂停会话。", parent=self.root)
            return
        if not self._recover_session(session.session_id, auto=False):
            self._refresh_selected_session_details()

    def _recover_session(self, session_id: str, *, auto: bool) -> bool:
        session = self.sessions.get(session_id)
        if session is None:
            return False
        if auto and UiStrategySessionsMixin._durable_recovery_needs_manual_check(session):
            return False
        if session.engine.is_running:
            return True
        record = self._recoverable_strategy_sessions.get(session_id)
        auto_restore_probe: dict[str, object] | None = None
        if auto:
            probe_cache = getattr(self, "_auto_restore_probe_cache", None)
            if isinstance(probe_cache, dict):
                cached_probe = probe_cache.pop(session_id, None)
                if isinstance(cached_probe, dict):
                    auto_restore_probe = cached_probe
        if record is None:
            record = self._build_recoverable_strategy_session_record(session)
            if record is not None:
                self._recoverable_strategy_sessions[session_id] = record
        if not session.recovery_supported:
            if not auto:
                self._enqueue_log(f"{session.log_prefix} 当前会话不支持恢复接管。")
            return False
        credentials = (
            auto_restore_probe.get("credentials")
            if auto_restore_probe is not None and auto_restore_probe.get("credentials") is not None
            else self._credentials_for_profile_or_none(session.api_name or (record.api_name if record is not None else ""))
        )
        if credentials is None:
            if not auto:
                self._enqueue_log(f"{session.log_prefix} 未找到该会话对应的 API 凭证，无法恢复接管。")
            return False
        trade_inst_id = str(
            (
                auto_restore_probe.get("trade_inst_id")
                if auto_restore_probe is not None and auto_restore_probe.get("trade_inst_id")
                else (session.config.trade_inst_id or session.config.inst_id or session.symbol)
            )
            or ""
        ).strip().upper()
        if not trade_inst_id:
            if not auto:
                self._enqueue_log(f"{session.log_prefix} 缺少交易标的，无法恢复接管。")
            return False
        if UiStrategySessionsMixin._uses_durable_strategy_recovery(session.config):
            return self._restart_durable_strategy(session, credentials)
        inst_type = (
            auto_restore_probe.get("inst_type")
            if auto_restore_probe is not None and auto_restore_probe.get("inst_type") is not None
            else infer_inst_type(trade_inst_id)
        )
        if auto_restore_probe is not None and "live_position" in auto_restore_probe:
            live_position = auto_restore_probe.get("live_position")
        else:
            try:
                positions = self._load_recoverable_live_positions(credentials, session.config, inst_type=inst_type)
                live_position = self._select_recoverable_live_position(session, positions)
            except Exception as exc:
                if not auto:
                    self._enqueue_log(f"{session.log_prefix} 读取当前持仓失败，暂时无法恢复接管：{exc}")
                return False
        trade = (
            auto_restore_probe.get("trade")
            if auto_restore_probe is not None and "trade" in auto_restore_probe
            else self._restore_session_trade_runtime_from_log(session) or session.active_trade
        )
        supports_position_recovery = (
            bool(auto_restore_probe.get("supports_position_recovery"))
            if auto_restore_probe is not None and "supports_position_recovery" in auto_restore_probe
            else UiStrategySessionsMixin._strategy_session_supports_position_recovery(session.config)
        )
        conflicting_session = self._find_recovery_claim_conflict(session_id, trade)
        if conflicting_session is not None:
            conflict_reason = (
                f"恢复接管已跳过：检测到会话 {conflicting_session.session_id} 正在占用同一笔仓位/保护单。"
            )
            if not auto:
                self._enqueue_log(f"{session.log_prefix} {conflict_reason}")
            session.status = "已停止"
            session.runtime_status = "已停止"
            session.stopped_at = datetime.now()
            session.ended_reason = conflict_reason
            self._remove_recoverable_strategy_session(session.session_id)
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, conflict_reason)
            return False
        pending_signal = str(trade.pending_signal or "").strip().lower() if trade is not None else ""
        pending_side = str(trade.pending_side or "").strip().lower() if trade is not None else ""
        can_recover_pending_entry = (
            supports_position_recovery
            and UiStrategySessionsMixin._session_trade_can_recover_pending_entry(trade)
        )
        pending_status = (
            auto_restore_probe.get("pending_status")
            if auto_restore_probe is not None and auto_restore_probe.get("pending_status_checked")
            else None
        )
        pending_state = str(getattr(pending_status, "state", "") or "").strip().lower()
        if can_recover_pending_entry:
            if pending_status is None:
                try:
                    pending_status = session.engine._get_order_with_retry(
                        credentials,
                        session.config,
                        inst_id=trade_inst_id,
                        ord_id=(trade.entry_order_id or "").strip() or None,
                        cl_ord_id=(trade.entry_client_order_id or "").strip() or None,
                    )
                except Exception as exc:
                    if not auto:
                        self._enqueue_log(f"{session.log_prefix} 回查未成交挂单失败，暂时无法恢复接管：{exc}")
                    return False
            if pending_status is None:
                return False
            pending_state = str(getattr(pending_status, "state", "") or "").strip().lower()
            if pending_state == "filled" and live_position is None:
                try:
                    positions = self._load_recoverable_live_positions(credentials, session.config, inst_type=inst_type)
                    live_position = self._select_recoverable_live_position(session, positions)
                except Exception:
                    live_position = None
            if pending_state == "live":
                trade_instrument = (
                    auto_restore_probe.get("trade_instrument")
                    if auto_restore_probe is not None and auto_restore_probe.get("trade_instrument_checked")
                    else None
                )
                if trade_instrument is None:
                    try:
                        trade_instrument = session.engine._get_instrument_with_retry(trade_inst_id)
                    except Exception as exc:
                        if not auto:
                            self._enqueue_log(f"{session.log_prefix} 读取交易标的信息失败，无法恢复挂单接管：{exc}")
                        return False

                def _monitor_pending() -> None:
                    session.engine._logger(
                        "检测到现有 OKX 未成交挂单，开始恢复动态挂单接管"
                        f" | 标的={trade_inst_id}"
                        f" | ordId={trade.entry_order_id or '-'}"
                        f" | clOrdId={trade.entry_client_order_id or '-'}"
                        f" | 方向={pending_signal.upper()}"
                        f" | 数量={format_decimal(trade.size)}"
                        f" | 挂单价={format_decimal(trade.pending_entry_reference)}"
                    )
                    session.engine.resume_dynamic_exchange_pending_order(
                        credentials,
                        session.config,
                        trade_instrument,
                        ord_id=(pending_status.ord_id or trade.entry_order_id or "").strip(),
                        cl_ord_id=(trade.entry_client_order_id or "").strip() or None,
                        candle_ts=int((trade.signal_bar_at or session.started_at).timestamp() * 1000),
                        entry_reference=trade.pending_entry_reference,
                        stop_loss=trade.pending_stop_price,
                        take_profit=trade.pending_take_profit or trade.pending_entry_reference,
                        size=trade.size,
                        side=pending_side,
                        signal=pending_signal,
                        stop_loss_algo_cl_ord_id=(trade.protective_algo_cl_ord_id or "").strip() or None,
                        stop_loss_algo_id=(trade.protective_algo_id or "").strip() or None,
                    )

                def _mark_recovery_back_to_running(status_note: str) -> None:
                    session.status = "运行中"
                    session.runtime_status = "等待信号"
                    session.pause_after_cleanup = False
                    session.market_condition_paused = False
                    session.stopped_at = None
                    session.ended_reason = ""
                    self._remove_recoverable_strategy_session(session.session_id)
                    self._upsert_session_row(session)
                    self._sync_strategy_history_from_session(session)
                    self._log_session_message(session, status_note)

                def _run_pending_recovery() -> None:
                    continue_main_loop = False
                    try:
                        _monitor_pending()
                        if not session.engine._stop_event.is_set():
                            continue_main_loop = True
                            set_recovery_state = getattr(session.engine, "set_recovery_runtime_state", None)
                            if callable(set_recovery_state):
                                set_recovery_state(session.runtime_state)
                            self.root.after(
                                0,
                                lambda: _mark_recovery_back_to_running(
                                    "恢复挂单接管已完成，已切回主策略循环，继续监控下一次信号。"
                                ),
                            )
                            session.engine._run(credentials, self._recovery_main_loop_config(session))
                    except Exception as exc:
                        session.engine._notify_error(session.config, str(exc))
                        session.engine._logger(f"策略停止，原因：{exc}")
                    finally:
                        if not continue_main_loop or session.engine._stop_event.is_set():
                            session.engine._stop_event.set()

                session.active_trade = trade
                session.status = "恢复中"
                session.runtime_status = UiStrategySessionsMixin._recovery_runtime_status_label("pending")
                session.stopped_at = None
                session.ended_reason = "恢复中"
                self._upsert_recoverable_strategy_session(session)
                self._upsert_session_row(session)
                self._sync_strategy_history_from_session(session)
                try:
                    session.engine.start_custom(
                        _run_pending_recovery,
                        thread_name=f"okx-{session.config.strategy_id}-recover-pending",
                    )
                except Exception as exc:
                    session.status = "待恢复"
                    session.runtime_status = "待恢复"
                    session.stopped_at = datetime.now()
                    session.ended_reason = "恢复启动失败"
                    self._upsert_session_row(session)
                    self._sync_strategy_history_from_session(session)
                    if not auto:
                        self._enqueue_log(f"{session.log_prefix} 恢复挂单接管启动失败：{exc}")
                    return False
                return True
            if live_position is not None and pending_state != "filled":
                reason = UiStrategySessionsMixin._reject_unmatched_live_position_reason(pending_state)
                session.status = "已停止"
                session.runtime_status = "已停止"
                session.stopped_at = datetime.now()
                session.ended_reason = reason
                self._remove_recoverable_strategy_session(session.session_id)
                self._upsert_session_row(session)
                self._sync_strategy_history_from_session(session)
                self._log_session_message(session, reason)
                if not auto:
                    self._enqueue_log(f"{session.log_prefix} {reason}")
                return False
        if live_position is None:
            if trade is None:
                if not auto:
                    self._enqueue_log(f"{session.log_prefix} 未检测到现有仓位或挂单，恢复为信号监听。")
                return self._restart_recoverable_signal_monitoring(session, credentials)
            if str(getattr(trade, "manual_reason", "") or "").strip().lower() == "manual_flatten":
                # A manual close may have filled before the application was
                # hot-upgraded. Reconcile that completed trade first, then
                # resume signal monitoring instead of marking the session
                # stopped merely because the position is already gone.
                trade.reconciliation_started = True
                self._start_session_trade_reconciliation(session, trade)
                return self._restart_recoverable_signal_monitoring(session, credentials)
            if not supports_position_recovery:
                reason = "恢复接管结束：该模式仅支持空闲等待信号自动重启，不支持未完成持仓/挂单自动接管。"
                session.status = "已停止"
                session.runtime_status = "已停止"
                session.stopped_at = datetime.now()
                session.ended_reason = reason
                self._remove_recoverable_strategy_session(session.session_id)
                self._upsert_session_row(session)
                self._sync_strategy_history_from_session(session)
                self._log_session_message(session, reason)
                if not auto:
                    self._enqueue_log(f"{session.log_prefix} {reason}")
                return False
            session.status = "已停止"
            session.runtime_status = "已停止"
            session.stopped_at = datetime.now()
            session.ended_reason = "恢复时未检测到可接管仓位"
            self._remove_recoverable_strategy_session(session.session_id)
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, "恢复接管结束：当前未检测到可接管仓位。")
            return False
        if trade is not None and trade.opened_logged_at is None and pending_state != "filled":
            reason = UiStrategySessionsMixin._reject_unmatched_live_position_reason(pending_state)
            session.status = "已停止"
            session.runtime_status = "已停止"
            session.stopped_at = datetime.now()
            session.ended_reason = reason
            self._remove_recoverable_strategy_session(session.session_id)
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, reason)
            if not auto:
                self._enqueue_log(f"{session.log_prefix} {reason}")
            return False
        if not supports_position_recovery:
            reason = "恢复接管结束：该模式仅支持空闲等待信号自动重启，不支持持仓中的自动接管。"
            session.status = "已停止"
            session.runtime_status = "已停止"
            session.stopped_at = datetime.now()
            session.ended_reason = reason
            self._remove_recoverable_strategy_session(session.session_id)
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, reason)
            if not auto:
                self._enqueue_log(f"{session.log_prefix} {reason}")
            return False
        trade_instrument = (
            auto_restore_probe.get("trade_instrument")
            if auto_restore_probe is not None and auto_restore_probe.get("trade_instrument_checked")
            else None
        )
        if trade_instrument is None:
            try:
                trade_instrument = session.engine._get_instrument_with_retry(trade_inst_id)
            except Exception as exc:
                if not auto:
                    self._enqueue_log(f"{session.log_prefix} 读取交易标的信息失败，无法恢复接管：{exc}")
                return False
        direction = (
            auto_restore_probe.get("direction")
            if auto_restore_probe is not None and auto_restore_probe.get("direction") is not None
            else self._recoverable_position_direction(live_position)
        )
        if direction is None:
            if not auto:
                self._enqueue_log(f"{session.log_prefix} 无法判断当前持仓方向，恢复接管已跳过。")
            return False
        if trade is None:
            trade = StrategyTradeRuntimeState(
                round_id=f"{session.session_id}-recovered-{datetime.now().strftime('%Y%m%d%H%M%S%f')}",
                opened_logged_at=session.started_at or datetime.now(),
                entry_price=live_position.avg_price or live_position.mark_price or live_position.last_price,
                size=abs(
                    live_position.avail_position
                    if live_position.avail_position not in {None, Decimal("0")}
                    else live_position.position
                ),
            )
        entry_price = trade.entry_price or live_position.avg_price or live_position.mark_price or live_position.last_price
        if entry_price is None or entry_price <= 0:
            if not auto:
                self._enqueue_log(f"{session.log_prefix} 缺少有效开仓价，恢复接管已跳过。")
            return False
        size = abs(live_position.avail_position if live_position.avail_position not in {None, Decimal('0')} else live_position.position)
        live_pos_side = str(live_position.pos_side or "").strip().lower()
        recovered_pos_side = live_pos_side if live_pos_side in {"long", "short"} else None
        position = FilledPosition(
            ord_id=trade.entry_order_id or f"recovered-{session.session_id}",
            cl_ord_id=trade.entry_client_order_id or None,
            inst_id=trade_inst_id,
            side="buy" if direction == "long" else "sell",
            close_side="sell" if direction == "long" else "buy",
            pos_side=recovered_pos_side,
            size=size,
            entry_price=entry_price,
            entry_ts=int((trade.opened_logged_at or session.started_at).timestamp() * 1000),
        )
        tp_sl_mode = str(session.config.tp_sl_mode or "").strip().lower()
        trade_management_mode = str(getattr(trade, "management_mode", "") or "").strip().lower()
        if tp_sl_mode != "local_trade":
            if trade_management_mode == "local_trade" or strategy_forces_local_trade(session.config.strategy_id):
                tp_sl_mode = "local_trade"
        take_profit_mode = str(session.config.take_profit_mode or "").strip().lower()
        fallback_to_managed_monitor = False
        if tp_sl_mode == "local_trade":
            stop_price = trade.current_stop_price or trade.initial_stop_price or trade.pending_stop_price
            if stop_price is None or stop_price <= 0:
                reason = "恢复接管结束：本地止盈止损缺少可恢复止损价。"
                session.status = "待恢复"
                session.runtime_status = "待恢复"
                session.ended_reason = reason
                self._upsert_session_row(session)
                self._sync_strategy_history_from_session(session)
                self._log_session_message(session, reason)
                if not auto:
                    self._enqueue_log(f"{session.log_prefix} {reason}")
                return False
            if trade.initial_stop_price is None:
                trade.initial_stop_price = stop_price
            trade.current_stop_price = stop_price
            risk_per_unit = abs(entry_price - stop_price)
            atr_stop_multiplier = Decimal(str(getattr(session.config, "atr_stop_multiplier", Decimal("1")) or "1"))
            atr_take_multiplier = Decimal(str(getattr(session.config, "atr_take_multiplier", Decimal("4")) or "4"))
            atr_value = risk_per_unit / atr_stop_multiplier if atr_stop_multiplier > 0 else risk_per_unit
            take_profit = trade.pending_take_profit
            if take_profit is None:
                take_offset = atr_value * atr_take_multiplier
                take_profit = entry_price + take_offset if direction == "long" else entry_price - take_offset
                trade.pending_take_profit = take_profit
            protection = ProtectionPlan(
                trigger_inst_id=trade_inst_id,
                trigger_price_type=session.config.tp_sl_trigger_type,
                take_profit=take_profit,
                stop_loss=stop_price,
                entry_reference=entry_price,
                atr_value=atr_value,
                direction=direction,
                candle_ts=int((trade.signal_bar_at or trade.opened_logged_at or session.started_at).timestamp() * 1000),
            )
            start_message = (
                "检测到现有 OKX 仓位，开始恢复本地止盈止损监控"
                f" | 标的={trade_inst_id}"
                f" | 方向={direction.upper()}"
                f" | 数量={format_decimal(size)}"
                f" | 当前止损={format_decimal(stop_price)}"
                f" | 止盈={format_decimal(take_profit)}"
            )

            def _monitor() -> None:
                if is_ema55_slope_short_strategy(session.config.strategy_id):
                    signal_inst_id = (session.config.inst_id or trade_inst_id).strip().upper() or trade_inst_id
                    signal_instrument = (
                        trade_instrument
                        if signal_inst_id == trade_instrument.inst_id
                        else session.engine._get_instrument_with_retry(signal_inst_id)
                    )
                    lookback = recommended_indicator_lookback(
                        session.config.ema_period,
                        session.config.trend_ema_period,
                        session.config.atr_period,
                        session.config.resolved_entry_reference_ema_period(),
                        DEFAULT_DEBUG_ATR_PERIOD,
                    )
                    session.engine._monitor_ema55_slope_short_local_exit(
                        credentials,
                        session.config,
                        signal_instrument=signal_instrument,
                        trade_instrument=trade_instrument,
                        position=position,
                        protection=protection,
                        lookback=lookback,
                    )
                    return
                session.engine._monitor_local_exit_v2(
                    credentials,
                    session.config,
                    trade_instrument,
                    position,
                    protection,
                )
        elif take_profit_mode == "dynamic":
            recovered_current_stop_loss: Decimal | None = None
            if auto_restore_probe is not None and auto_restore_probe.get("protective_order_checked"):
                protective_order = auto_restore_probe.get("protective_order")
            else:
                protective_order = self._find_recoverable_protective_order(
                    credentials,
                    session,
                    inst_type=inst_type,
                    inst_id=trade_inst_id,
                    direction=direction,
                )
            if protective_order is not None:
                stop_price = protective_order.stop_loss_trigger_price or protective_order.trigger_price
                if stop_price is not None:
                    # 恢复时以 OKX 当前算法单的触发价为准，不能继续使用可能落后的会话缓存。
                    recovered_current_stop_loss = stop_price
                    if trade.initial_stop_price is None:
                        trade.initial_stop_price = stop_price
                    trade.current_stop_price = stop_price
                if not trade.protective_algo_id:
                    trade.protective_algo_id = (protective_order.algo_id or "").strip() or None
                if not trade.protective_algo_cl_ord_id:
                    trade.protective_algo_cl_ord_id = (
                        (protective_order.algo_client_order_id or protective_order.client_order_id or "").strip() or None
                    )
            if trade.initial_stop_price is None or not (trade.protective_algo_id or trade.protective_algo_cl_ord_id):
                fallback_to_managed_monitor = True
                start_message = (
                    "检测到现有 OKX 仓位，但未找到可接管的止损算法单，恢复为托管持仓监控"
                    f" | 标的={trade_inst_id}"
                    f" | 方向={direction.upper()}"
                    f" | 数量={format_decimal(size)}"
                )

                def _monitor() -> None:
                    session.engine._monitor_exchange_managed_position_until_closed(
                        credentials,
                        session.config,
                        trade_instrument=trade_instrument,
                        position=position,
                    )
            else:
                start_message = (
                    "检测到现有 OKX 仓位，开始恢复动态止损接管"
                    f" | 标的={trade_inst_id}"
                    f" | 方向={direction.upper()}"
                    f" | 数量={format_decimal(size)}"
                    f" | 当前止损={format_decimal(trade.current_stop_price or trade.initial_stop_price)}"
                    f" | algoClOrdId={trade.protective_algo_cl_ord_id or '-'}"
                )

                def _monitor() -> None:
                    session.engine._monitor_exchange_dynamic_stop(
                        credentials,
                        session.config,
                        trade_instrument=trade_instrument,
                        position=position,
                        initial_stop_loss=trade.initial_stop_price,
                        current_stop_loss=recovered_current_stop_loss or trade.current_stop_price,
                        stop_loss_algo_cl_ord_id=trade.protective_algo_cl_ord_id,
                        stop_loss_algo_id=trade.protective_algo_id,
                    )
        else:
            start_message = (
                "检测到现有 OKX 仓位，开始恢复托管持仓监控"
                f" | 标的={trade_inst_id}"
                f" | 方向={direction.upper()}"
                f" | 数量={format_decimal(size)}"
            )

            def _monitor() -> None:
                session.engine._monitor_exchange_managed_position_until_closed(
                    credentials,
                    session.config,
                    trade_instrument=trade_instrument,
                    position=position,
                )

        def _mark_recovery_back_to_running(status_note: str) -> None:
            session.status = "运行中"
            session.runtime_status = "等待信号"
            session.pause_after_cleanup = False
            session.market_condition_paused = False
            session.stopped_at = None
            session.ended_reason = ""
            self._remove_recoverable_strategy_session(session.session_id)
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, status_note)

        def _run_recovery() -> None:
            continue_main_loop = False
            try:
                session.engine._logger(start_message)
                _monitor()
                if not session.engine._stop_event.is_set():
                    session.engine._logger("恢复持仓接管结束，等待上一轮结算完成后切回主策略循环。")
                    wait_for_settlement = getattr(session.engine, "_wait_for_trade_settlement", None)
                    if callable(wait_for_settlement) and not wait_for_settlement():
                        return
                    continue_main_loop = True
                    self.root.after(
                        0,
                        lambda: _mark_recovery_back_to_running(
                            "恢复持仓接管已完成，已切回主策略循环，继续监控下一次信号。"
                        ),
                    )
                    session.engine._run(credentials, self._recovery_main_loop_config(session))
            except Exception as exc:
                session.engine._notify_error(session.config, str(exc))
                session.engine._logger(f"策略停止，原因：{exc}")
            finally:
                if not continue_main_loop or session.engine._stop_event.is_set():
                    session.engine._stop_event.set()

        session.active_trade = trade
        session.status = "恢复中"
        session.runtime_status = UiStrategySessionsMixin._recovery_runtime_status_label(
            "managed_position" if fallback_to_managed_monitor else "position"
        )
        session.stopped_at = None
        session.ended_reason = "恢复为托管持仓监控" if fallback_to_managed_monitor else "恢复中"
        self._upsert_recoverable_strategy_session(session)
        self._upsert_session_row(session)
        self._sync_strategy_history_from_session(session)
        try:
            session.engine.start_custom(
                _run_recovery,
                thread_name=f"okx-{session.config.strategy_id}-recover",
            )
        except Exception as exc:
            session.status = "待恢复"
            session.runtime_status = "待恢复"
            session.stopped_at = datetime.now()
            session.ended_reason = "恢复启动失败"
            self._upsert_session_row(session)
            self._sync_strategy_history_from_session(session)
            if not auto:
                self._enqueue_log(f"{session.log_prefix} 恢复接管启动失败：{exc}")
            return False
        return True

    @staticmethod
    def _recovery_claim_tokens(trade: StrategyTradeRuntimeState | None) -> set[str]:
        if trade is None:
            return set()
        tokens: set[str] = set()
        for prefix, value in (
            ("ord", trade.entry_order_id),
            ("cl", trade.entry_client_order_id),
            ("algo", trade.protective_algo_id),
            ("algoCl", trade.protective_algo_cl_ord_id),
        ):
            normalized = str(value or "").strip()
            if normalized:
                tokens.add(f"{prefix}:{normalized}")
        return tokens

    def _find_recovery_claim_conflict(
        self,
        session_id: str,
        trade: StrategyTradeRuntimeState | None,
    ) -> StrategySession | None:
        target_tokens = self._recovery_claim_tokens(trade)
        if not target_tokens:
            return None
        for other_session_id, other_session in self.sessions.items():
            if other_session_id == session_id:
                continue
            if not (
                other_session.engine.is_running
                or other_session.status in {"运行中", "恢复中"}
            ):
                continue
            other_trade = other_session.active_trade
            other_tokens = self._recovery_claim_tokens(other_trade)
            if other_tokens and (target_tokens & other_tokens):
                return other_session
        return None

    @staticmethod
    def _session_should_transition_to_recoverable(session: StrategySession) -> bool:
        if not session.recovery_supported:
            return False
        trade = session.active_trade
        if trade is None or trade.reconciliation_started:
            return False
        if not QuantApp._strategy_session_supports_position_recovery(session.config):
            return False
        if not QuantApp._session_trade_has_recoverable_state(trade):
            return False
        last_message = str(getattr(session, "last_message", "") or "").strip()
        if QuantApp._session_message_marks_trade_terminal(last_message):
            return False
        return True

    @staticmethod
    def _session_trade_has_recoverable_state(trade: StrategyTradeRuntimeState | None) -> bool:
        if trade is None or trade.reconciliation_started:
            return False
        if trade.opened_logged_at is not None:
            return True
        return any(
            str(value or "").strip()
            for value in (
                trade.entry_order_id,
                trade.entry_client_order_id,
                trade.protective_algo_id,
                trade.protective_algo_cl_ord_id,
            )
        )

    @staticmethod
    def _session_message_marks_trade_terminal(message: str) -> bool:
        text = str(message or "").strip()
        if not text:
            return False
        if text.startswith("策略停止，原因："):
            reason = text.partition("：")[2].strip()
            unrecoverable_stop_markers = (
                "拒绝接管现有持仓",
                "交易所持仓侧与策略预期不一致",
            )
            if any(marker in reason for marker in unrecoverable_stop_markers):
                return True
        terminal_markers = (
            "未检测到策略持仓，OKX 动态止损监控结束。",
            "未检测到策略持仓，交易员虚拟止损监控结束。",
            "检测到 OKX 托管持仓已结束。",
            "未再检测到策略持仓，视为本轮 OKX 托管持仓已结束。",
            "推断该止损已触发，结束 OKX 动态止损监控。",
            "本轮持仓已结束，继续监控下一次信号。",
            "仓位关闭已确认",
            "人工平仓已确认",
            "本次本地止盈止损流程已结束。",
        )
        return any(marker in text for marker in terminal_markers)

    def _track_session_trade_runtime_with_observed_at(
        self,
        session: StrategySession,
        message: str,
        *,
        observed_at: datetime,
        allow_reconciliation: bool = True,
    ) -> None:
        self._update_session_continuity_state(session, message, observed_at=observed_at)
        signal_bar_at = _extract_session_bar_time(message)
        if "准备挂单" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            entry_reference = _extract_log_field_decimal(message, "开仓价")
            if entry_reference is not None:
                trade.pending_entry_reference = entry_reference
            stop_price = _extract_log_field_decimal(message, "止损")
            if stop_price is not None:
                trade.pending_stop_price = stop_price
            take_profit = _extract_log_field_decimal(message, "止盈")
            if take_profit is not None:
                trade.pending_take_profit = take_profit
            size = _extract_log_field_decimal(message, "数量")
            if size is not None:
                trade.size = size
            direction = _extract_log_field(message, "方向")
            if direction:
                direction_norm = direction.strip().lower()
                if direction_norm in {"long", "short"}:
                    trade.pending_signal = direction_norm
                    trade.pending_side = "buy" if direction_norm == "long" else "sell"
            return
        if "准备本地下单" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            entry_reference = _extract_log_field_decimal(message, "预估入场价")
            if entry_reference is not None:
                trade.pending_entry_reference = entry_reference
            size = _extract_log_field_decimal(message, "数量")
            if size is not None:
                trade.size = size
            signal_direction = _extract_log_field(message, "信号方向")
            if signal_direction:
                direction_norm = signal_direction.strip().lower()
                if direction_norm in {"long", "short"}:
                    trade.pending_signal = direction_norm
            actual_side = _extract_log_field(message, "实际下单方向")
            if actual_side:
                side_norm = actual_side.strip().lower()
                if side_norm in {"buy", "sell"}:
                    trade.pending_side = side_norm
                    if not trade.pending_signal:
                        trade.pending_signal = "long" if side_norm == "buy" else "short"
            return
        if "挂单已提交到 OKX" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            entry_order_id = _extract_log_field(message, "ordId")
            if entry_order_id:
                trade.entry_order_id = entry_order_id
            return
        if "本地下单成交" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            trade.opened_logged_at = observed_at
            entry_order_id = _extract_log_field(message, "ordId")
            if entry_order_id:
                trade.entry_order_id = entry_order_id
            entry_price = _extract_log_field_decimal(message, "成交均价")
            if entry_price is not None:
                trade.entry_price = entry_price
            size = _extract_log_field_decimal(message, "成交数量")
            if size is not None:
                trade.size = size
            if trade.pending_entry_reference is None and entry_price is not None:
                trade.pending_entry_reference = entry_price
            QuantApp._trader_desk_sync_open_trade_state(self, session)
            return
        if "委托追踪" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            client_order_id = _extract_log_field(message, "clOrdId")
            if client_order_id:
                trade.entry_client_order_id = client_order_id
            return
        if "挂单已成交" in message:
            trade = self._ensure_session_trade_runtime(session, observed_at=observed_at, signal_bar_at=signal_bar_at)
            trade.opened_logged_at = observed_at
            entry_order_id = _extract_log_field(message, "ordId")
            if entry_order_id:
                trade.entry_order_id = entry_order_id
            entry_price = _extract_log_field_decimal(message, "开仓价")
            if entry_price is not None:
                trade.entry_price = entry_price
            size = _extract_log_field_decimal(message, "数量")
            if size is not None:
                trade.size = size
            if trade.pending_entry_reference is None and entry_price is not None:
                trade.pending_entry_reference = entry_price
            QuantApp._trader_desk_sync_open_trade_state(self, session)
            return
        if "交易员虚拟止损监控启动" in message:
            trade = session.active_trade
            if trade is None:
                return
            trade.management_mode = "trader_virtual_stop"
            stop_price = _extract_log_field_decimal(message, "策略止损")
            if stop_price is not None:
                if trade.initial_stop_price is None:
                    trade.initial_stop_price = stop_price
                trade.current_stop_price = stop_price
            return
        if "交易员动态止盈保护价已上移" in message:
            trade = session.active_trade
            if trade is None:
                return
            new_stop = _extract_log_field_decimal(message, "新保护价") or _extract_log_field_decimal(message, "保护价")
            if new_stop is not None:
                trade.current_stop_price = new_stop
            return
        if "交易员虚拟止损已触发（不平仓）" in message:
            trade = session.active_trade
            if trade is None:
                return
            stop_price = _extract_log_field_decimal(message, "策略止损")
            if stop_price is not None:
                trade.current_stop_price = stop_price
            return
        if "初始 OKX 止损已提交" in message or "初始 OKX 止损已补挂" in message:
            trade = session.active_trade
            if trade is None:
                return
            trade.management_mode = "exchange_dynamic"
            algo_cl_ord_id = _extract_log_field(message, "algoClOrdId")
            if algo_cl_ord_id:
                trade.protective_algo_cl_ord_id = algo_cl_ord_id
            stop_price = _extract_log_field_decimal(message, "止损")
            if stop_price is not None:
                if trade.initial_stop_price is None:
                    trade.initial_stop_price = stop_price
                trade.current_stop_price = stop_price
            take_profit = _extract_log_field_decimal(message, "止盈")
            if take_profit is not None:
                trade.pending_take_profit = take_profit
            return
        if "开始本地止盈止损监控" in message:
            trade = session.active_trade
            if trade is None:
                return
            trade.management_mode = "local_trade"
            stop_price = _extract_log_field_decimal(message, "止损")
            if stop_price is not None:
                if trade.initial_stop_price is None:
                    trade.initial_stop_price = stop_price
                trade.current_stop_price = stop_price
            take_profit = _extract_log_field_decimal(message, "止盈")
            if take_profit is not None:
                trade.pending_take_profit = take_profit
            return
        if "人工提前平仓已提交" in message:
            trade = session.active_trade
            if trade is None:
                return
            # Preserve the manual-close intent when the server is hot-upgraded
            # and the session runtime is rebuilt from its independent log.
            trade.management_mode = "manual"
            trade.manual_reason = "manual_flatten"
            trade.manual_override_stop_price = None
            trade.manual_override_at = observed_at
            # Hot upgrade/recovery rebuilds the runtime from the independent
            # log.  Restore the exact manual close order so reconciliation can
            # match its fills even though it has no strategy clOrdId.
            exit_order_id = _extract_log_field(message, "ordId")
            if exit_order_id:
                trade.exit_order_id = exit_order_id
            trade.close_reason_hint = "人工提前平仓"
            try:
                session.engine.mark_manual_flatten()
            except Exception:
                pass
            return
        local_close_reason_hint = QuantApp._strategy_trade_local_close_reason_hint(message)
        if local_close_reason_hint:
            trade = session.active_trade
            if trade is None:
                return
            trade.closed_logged_at = observed_at
            trade.close_reason_hint = local_close_reason_hint
            exit_order_id = _extract_log_field(message, "ordId")
            if exit_order_id:
                trade.exit_order_id = exit_order_id
            exit_price = _extract_log_field_decimal(message, "成交均价")
            if exit_price is not None:
                trade.exit_price = exit_price
            exit_size = _extract_log_field_decimal(message, "成交数量")
            if exit_size is not None:
                trade.exit_size = exit_size
            return
        if "OKX 动态止损已上移" in message:
            trade = session.active_trade
            if trade is None:
                return
            new_stop = _extract_log_field_decimal(message, "新止损") or _extract_log_field_decimal(message, "止损")
            if new_stop is not None:
                trade.current_stop_price = new_stop
            return
        if "策略停止，原因：" in message:
            trade = session.active_trade
            if trade is not None and not QuantApp._session_trade_has_recoverable_state(trade):
                self._clear_session_manual_management_state(session)
                session.active_trade = None
            return
        if (
            "本轮持仓已结束，继续监控下一次信号。" in message
            or "仓位关闭已确认" in message
            or "人工平仓已确认" in message
        ):
            trade = session.active_trade
            if trade is None or trade.reconciliation_started:
                return
            if not allow_reconciliation:
                self._clear_session_manual_management_state(session)
                session.active_trade = None
                return
            trade.reconciliation_started = True
            self._start_session_trade_reconciliation(session, trade)
            return
        if "本次本地止盈止损流程已结束。" in message:
            trade = session.active_trade
            if trade is None or trade.reconciliation_started:
                return
            if not allow_reconciliation:
                self._clear_session_manual_management_state(session)
                session.active_trade = None
                return
            trade.reconciliation_started = True
            self._start_session_trade_reconciliation(session, trade)
            return
        if (
            "未检测到策略持仓，OKX 动态止损监控结束。" in message
            or "未检测到策略持仓，交易员虚拟止损监控结束。" in message
            or "检测到 OKX 托管持仓已结束。" in message
            or "未再检测到策略持仓，视为本轮 OKX 托管持仓已结束。" in message
            or "推断该止损已触发，结束 OKX 动态止损监控。" in message
        ):
            trade = session.active_trade
            if trade is None or trade.reconciliation_started:
                return
            if not allow_reconciliation:
                self._clear_session_manual_management_state(session)
                session.active_trade = None
                return
            trade.reconciliation_started = True
            self._start_session_trade_reconciliation(session, trade)

    def _track_session_trade_runtime(self, session: StrategySession, message: str) -> None:
        self._track_session_trade_runtime_with_observed_at(
            session,
            message,
            observed_at=datetime.now(),
        )

    def _request_stop_strategy_session(
        self,
        session_id: str,
        *,
        ended_reason: str,
        source_label: str,
        show_dialog: bool,
        preserve_recovery: bool = False,
    ) -> bool:
        session = self.sessions.get(session_id)
        if session is None:
            return False
        if session.stop_cleanup_in_progress:
            if show_dialog:
                messagebox.showinfo("提示", "这个策略正在执行停止清理，请稍等。")
            return False
        if not session.engine.is_running:
            if session.status in {"待恢复", "恢复中", "已暂停"}:
                session.stop_cleanup_in_progress = False
                session.pause_after_cleanup = bool(preserve_recovery)
                session.status = "已暂停" if preserve_recovery else "已停止"
                session.runtime_status = "已暂停" if preserve_recovery else "已停止"
                session.stopped_at = datetime.now()
                session.ended_reason = ended_reason
                if not preserve_recovery:
                    self._clear_session_manual_management_state(session)
                    session.active_trade = None
                    self._remove_recoverable_strategy_session(session.session_id)
                else:
                    self._upsert_recoverable_strategy_session(session)
                self._upsert_session_row(session)
                self._refresh_selected_session_details()
                self._sync_strategy_history_from_session(session)
                self._log_session_message(
                    session,
                    f"{source_label}，已标记为{'已暂停，可恢复' if preserve_recovery else '已停止'}。",
                )
                return True
            if show_dialog:
                messagebox.showinfo("提示", "这个策略已经停止了。")
            return False
        if session.config.run_mode == "signal_only":
            session.pause_after_cleanup = bool(preserve_recovery)
            session.stop_cleanup_in_progress = True
            session.status = "暂停中" if preserve_recovery else "停止中"
            session.runtime_status = session.status
            session.ended_reason = ended_reason
            session.engine.stop()
            session.engine.wait_stopped(timeout=1.5)
            session.stop_cleanup_in_progress = False
            session.status = "已暂停" if preserve_recovery else "已停止"
            session.runtime_status = session.status
            session.stopped_at = datetime.now()
            if preserve_recovery:
                self._upsert_recoverable_strategy_session(session)
            else:
                self._remove_recoverable_strategy_session(session.session_id)
            self._upsert_session_row(session)
            self._refresh_selected_session_details()
            self._sync_strategy_history_from_session(session)
            self._log_session_message(
                session,
                f"{source_label}，已标记为{'已暂停，可恢复' if preserve_recovery else '已停止'}。",
            )
            return True

        credentials = self._credentials_for_profile_or_none(session.api_name)
        session.engine.stop()
        QuantApp._mark_strategy_session_stopped_pending_audit(
            self,
            session,
            ended_reason=ended_reason,
            show_dialog=show_dialog,
            preserve_recovery=preserve_recovery,
        )
        self._log_session_message(session, f"{source_label}，策略线程已停止，后台继续检查本策略委托与持仓。")
        if credentials is None:
            session.stop_cleanup_in_progress = False
            session.ended_reason = f"{ended_reason}（未找到对应API凭证，未执行撤单检查）"
            self._upsert_session_row(session)
            self._refresh_selected_session_details()
            self._sync_strategy_history_from_session(session)
            self._log_session_message(session, "停止清理失败：未找到该会话对应的 API 凭证，请人工检查委托与仓位。")
            if show_dialog:
                messagebox.showwarning(
                    "停止提醒",
                    "策略线程已收到停止请求，但当前找不到该会话对应的 API 凭证。\n\n请人工检查：\n- 当前委托是否还有残留\n- 是否已经成交并留下仓位",
                )
            return False
        threading.Thread(
            target=self._stop_session_cleanup_worker,
            args=(session.session_id, credentials),
            daemon=True,
        ).start()
        return True

    def _history_record_from_payload(self, payload: dict[str, object]) -> StrategyHistoryRecord | None:
        started_at = _parse_datetime_snapshot(payload.get("started_at"))
        if started_at is None:
            return None
        config_snapshot = payload.get("config_snapshot")
        return StrategyHistoryRecord(
            record_id=str(payload.get("record_id", "")).strip(),
            session_id=str(payload.get("session_id", "")).strip(),
            api_name=str(payload.get("api_name", "")).strip(),
            strategy_id=str(payload.get("strategy_id", "")).strip(),
            strategy_name=str(payload.get("strategy_name", "")).strip(),
            symbol=str(payload.get("symbol", "")).strip(),
            direction_label=str(payload.get("direction_label", "")).strip(),
            run_mode_label=str(payload.get("run_mode_label", "")).strip(),
            status=str(payload.get("status", "")).strip() or "已停止",
            started_at=started_at,
            stopped_at=_parse_datetime_snapshot(payload.get("stopped_at")),
            ended_reason=str(payload.get("ended_reason", "")).strip(),
            log_file_path=str(payload.get("log_file_path", "")).strip(),
            updated_at=_parse_datetime_snapshot(payload.get("updated_at")),
            config_snapshot=dict(config_snapshot) if isinstance(config_snapshot, dict) else {},
            trade_count=max(0, int(payload.get("trade_count", 0) or 0)),
            win_count=max(0, int(payload.get("win_count", 0) or 0)),
            gross_pnl_total=_parse_decimal_snapshot(payload.get("gross_pnl_total")),
            fee_total=_parse_decimal_snapshot(payload.get("fee_total")),
            funding_total=_parse_decimal_snapshot(payload.get("funding_total")),
            net_pnl_total=_parse_decimal_snapshot(payload.get("net_pnl_total")),
            last_net_pnl=_parse_decimal_snapshot(payload.get("last_net_pnl"), default=None),
            last_close_reason=str(payload.get("last_close_reason", "")).strip(),
            strategy_group_id=str(payload.get("strategy_group_id", "")).strip()
            or build_strategy_group_id(
                api_name=str(payload.get("api_name", "")).strip(),
                strategy_id=str(payload.get("strategy_id", "")).strip(),
                strategy_name=str(payload.get("strategy_name", "")).strip(),
                symbol=str(payload.get("symbol", "")).strip(),
                direction_label=str(payload.get("direction_label", "")).strip(),
                run_mode_label=str(payload.get("run_mode_label", "")).strip(),
                config_snapshot=dict(config_snapshot) if isinstance(config_snapshot, dict) else {},
                trader_id=str((config_snapshot or {}).get("trader_id", "")) if isinstance(config_snapshot, dict) else "",
            ),
        )

    @staticmethod
    def _history_record_payload(record: StrategyHistoryRecord) -> dict[str, object]:
        return {
            "record_id": record.record_id,
            "session_id": record.session_id,
            "api_name": record.api_name,
            "strategy_id": record.strategy_id,
            "strategy_name": record.strategy_name,
            "symbol": record.symbol,
            "direction_label": record.direction_label,
            "run_mode_label": record.run_mode_label,
            "status": record.status,
            "started_at": record.started_at.isoformat(timespec="seconds"),
            "stopped_at": record.stopped_at.isoformat(timespec="seconds") if record.stopped_at is not None else None,
            "ended_reason": record.ended_reason,
            "log_file_path": record.log_file_path,
            "updated_at": record.updated_at.isoformat(timespec="seconds") if record.updated_at is not None else None,
            "config_snapshot": dict(record.config_snapshot),
            "trade_count": record.trade_count,
            "win_count": record.win_count,
            "gross_pnl_total": format(record.gross_pnl_total, "f"),
            "fee_total": format(record.fee_total, "f"),
            "funding_total": format(record.funding_total, "f"),
            "net_pnl_total": format(record.net_pnl_total, "f"),
            "last_net_pnl": format(record.last_net_pnl, "f") if record.last_net_pnl is not None else "",
            "last_close_reason": record.last_close_reason,
            "strategy_group_id": record.strategy_group_id,
        }

    def _sort_strategy_history_records(self) -> None:
        self._strategy_history_records.sort(
            key=lambda item: (item.started_at.isoformat(timespec="seconds"), item.record_id),
            reverse=True,
        )

    def _save_strategy_history_records(self) -> None:
        self._sort_strategy_history_records()
        try:
            save_strategy_history_snapshot(
                [self._history_record_payload(record) for record in self._strategy_history_records]
            )
        except Exception as exc:
            self._enqueue_log(f"保存策略历史失败：{exc}")

    def _trade_ledger_record_from_payload(self, payload: dict[str, object]) -> StrategyTradeLedgerRecord | None:
        closed_at = _parse_datetime_snapshot(payload.get("closed_at"))
        if closed_at is None:
            return None
        return StrategyTradeLedgerRecord(
            record_id=str(payload.get("record_id", "")).strip(),
            history_record_id=str(payload.get("history_record_id", "")).strip(),
            session_id=str(payload.get("session_id", "")).strip(),
            api_name=str(payload.get("api_name", "")).strip(),
            strategy_id=str(payload.get("strategy_id", "")).strip(),
            strategy_name=str(payload.get("strategy_name", "")).strip(),
            strategy_group_id=str(payload.get("strategy_group_id", "")).strip(),
            symbol=str(payload.get("symbol", "")).strip(),
            direction_label=str(payload.get("direction_label", "")).strip(),
            run_mode_label=str(payload.get("run_mode_label", "")).strip(),
            environment=str(payload.get("environment", "")).strip(),
            signal_bar_at=_parse_datetime_snapshot(payload.get("signal_bar_at")),
            opened_at=_parse_datetime_snapshot(payload.get("opened_at")),
            closed_at=closed_at,
            round_id=str(payload.get("round_id", "")).strip(),
            entry_order_id=str(payload.get("entry_order_id", "")).strip(),
            entry_client_order_id=str(payload.get("entry_client_order_id", "")).strip(),
            exit_order_id=str(payload.get("exit_order_id", "")).strip(),
            protective_algo_id=str(payload.get("protective_algo_id", "")).strip(),
            protective_algo_cl_ord_id=str(payload.get("protective_algo_cl_ord_id", "")).strip(),
            entry_price=_parse_decimal_snapshot(payload.get("entry_price"), default=None) if payload.get("entry_price") else None,
            exit_price=_parse_decimal_snapshot(payload.get("exit_price"), default=None) if payload.get("exit_price") else None,
            size=_parse_decimal_snapshot(payload.get("size"), default=None) if payload.get("size") else None,
            entry_fee=_parse_decimal_snapshot(payload.get("entry_fee"), default=None) if payload.get("entry_fee") else None,
            exit_fee=_parse_decimal_snapshot(payload.get("exit_fee"), default=None) if payload.get("exit_fee") else None,
            funding_fee=_parse_decimal_snapshot(payload.get("funding_fee"), default=None) if payload.get("funding_fee") else None,
            gross_pnl=_parse_decimal_snapshot(payload.get("gross_pnl"), default=None) if payload.get("gross_pnl") else None,
            net_pnl=_parse_decimal_snapshot(payload.get("net_pnl"), default=None) if payload.get("net_pnl") else None,
            close_reason=str(payload.get("close_reason", "")).strip(),
            reason_confidence=str(payload.get("reason_confidence", "")).strip() or "low",
            summary_note=str(payload.get("summary_note", "")).strip(),
            planned_initial_risk_usdt=_parse_decimal_snapshot(payload.get("planned_initial_risk_usdt"), default=None) if payload.get("planned_initial_risk_usdt") else None,
            actual_price_loss_usdt=_parse_decimal_snapshot(payload.get("actual_price_loss_usdt"), default=None) if payload.get("actual_price_loss_usdt") else None,
            effective_stop_price_at_exit=_parse_decimal_snapshot(payload.get("effective_stop_price_at_exit"), default=None) if payload.get("effective_stop_price_at_exit") else None,
            stop_slippage_price=_parse_decimal_snapshot(payload.get("stop_slippage_price"), default=None) if payload.get("stop_slippage_price") else None,
            stop_slippage_usdt=_parse_decimal_snapshot(payload.get("stop_slippage_usdt"), default=None) if payload.get("stop_slippage_usdt") else None,
            stop_overrun_usdt=_parse_decimal_snapshot(payload.get("stop_overrun_usdt"), default=None) if payload.get("stop_overrun_usdt") else None,
            stop_overrun_pct=_parse_decimal_snapshot(payload.get("stop_overrun_pct"), default=None) if payload.get("stop_overrun_pct") else None,
            stop_execution_status=str(payload.get("stop_execution_status", "")).strip(),
            updated_at=_parse_datetime_snapshot(payload.get("updated_at")),
            semi_auto_pool_id=str(payload.get("semi_auto_pool_id", "")).strip(),
            semi_auto_task_id=str(payload.get("semi_auto_task_id", "")).strip(),
        )

    @staticmethod
    def _trade_ledger_payload(record: StrategyTradeLedgerRecord) -> dict[str, object]:
        return {
            "record_id": record.record_id,
            "history_record_id": record.history_record_id,
            "session_id": record.session_id,
            "round_id": record.round_id,
            "api_name": record.api_name,
            "strategy_id": record.strategy_id,
            "strategy_name": record.strategy_name,
            "strategy_group_id": record.strategy_group_id,
            "symbol": record.symbol,
            "direction_label": record.direction_label,
            "run_mode_label": record.run_mode_label,
            "environment": record.environment,
            "signal_bar_at": record.signal_bar_at.isoformat(timespec="seconds") if record.signal_bar_at is not None else None,
            "opened_at": record.opened_at.isoformat(timespec="seconds") if record.opened_at is not None else None,
            "closed_at": record.closed_at.isoformat(timespec="seconds"),
            "entry_order_id": record.entry_order_id,
            "entry_client_order_id": record.entry_client_order_id,
            "exit_order_id": record.exit_order_id,
            "protective_algo_id": record.protective_algo_id,
            "protective_algo_cl_ord_id": record.protective_algo_cl_ord_id,
            "entry_price": format(record.entry_price, "f") if record.entry_price is not None else None,
            "exit_price": format(record.exit_price, "f") if record.exit_price is not None else None,
            "size": format(record.size, "f") if record.size is not None else None,
            "entry_fee": format(record.entry_fee, "f") if record.entry_fee is not None else None,
            "exit_fee": format(record.exit_fee, "f") if record.exit_fee is not None else None,
            "funding_fee": format(record.funding_fee, "f") if record.funding_fee is not None else None,
            "gross_pnl": format(record.gross_pnl, "f") if record.gross_pnl is not None else None,
            "net_pnl": format(record.net_pnl, "f") if record.net_pnl is not None else None,
            "close_reason": record.close_reason,
            "reason_confidence": record.reason_confidence,
            "summary_note": record.summary_note,
            "planned_initial_risk_usdt": format(record.planned_initial_risk_usdt, "f") if record.planned_initial_risk_usdt is not None else None,
            "actual_price_loss_usdt": format(record.actual_price_loss_usdt, "f") if record.actual_price_loss_usdt is not None else None,
            "effective_stop_price_at_exit": format(record.effective_stop_price_at_exit, "f") if record.effective_stop_price_at_exit is not None else None,
            "stop_slippage_price": format(record.stop_slippage_price, "f") if record.stop_slippage_price is not None else None,
            "stop_slippage_usdt": format(record.stop_slippage_usdt, "f") if record.stop_slippage_usdt is not None else None,
            "stop_overrun_usdt": format(record.stop_overrun_usdt, "f") if record.stop_overrun_usdt is not None else None,
            "stop_overrun_pct": format(record.stop_overrun_pct, "f") if record.stop_overrun_pct is not None else None,
            "stop_execution_status": record.stop_execution_status,
            "updated_at": record.updated_at.isoformat(timespec="seconds") if record.updated_at is not None else None,
            "semi_auto_pool_id": record.semi_auto_pool_id,
            "semi_auto_task_id": record.semi_auto_task_id,
        }

    def _sort_strategy_trade_ledger_records(self) -> None:
        self._strategy_trade_ledger_records.sort(
            key=lambda item: (item.closed_at.isoformat(timespec="seconds"), item.record_id),
            reverse=True,
        )

    def _save_strategy_trade_ledger_records(self) -> None:
        self._sort_strategy_trade_ledger_records()
        try:
            save_strategy_trade_ledger_snapshot(
                [self._trade_ledger_payload(record) for record in self._strategy_trade_ledger_records]
            )
        except Exception as exc:
            self._enqueue_log(f"保存策略交易账本失败：{exc}")

    def _load_strategy_trade_ledger(self) -> None:
        # Migrate closed rounds that were only present in legacy session logs
        # (notably manual closes interrupted by a hot upgrade) before loading
        # the in-memory ledger.  This uses local history caches only and is
        # intentionally idempotent, so it does not add exchange requests.
        try:
            from okx_quant.strategy_trade_ledger_backfill import backfill_strategy_trade_ledger

            history_strategy_ids = tuple(
                dict.fromkeys(
                    str(record.strategy_id or "").strip()
                    for record in self._strategy_history_records
                    if str(record.strategy_id or "").strip()
                )
            )
            if history_strategy_ids:
                backfill_result = backfill_strategy_trade_ledger(
                    strategy_ids=history_strategy_ids,
                    write=True,
                )
            else:
                backfill_result = backfill_strategy_trade_ledger(write=True)
            if backfill_result.added_record_count or backfill_result.updated_history_count:
                self._enqueue_log(
                    "历史交易账本回补完成"
                    f" | 新增={backfill_result.added_record_count}"
                    f" | 更新历史={backfill_result.updated_history_count}"
                )
        except Exception as exc:
            # A migration failure must never prevent the normal UI/strategy
            # startup path; the next refresh or startup can retry it.
            self._enqueue_log(f"历史交易账本回补跳过：{exc}")
        try:
            snapshot = load_strategy_trade_ledger_snapshot()
        except Exception as exc:
            self._enqueue_log(f"读取策略交易账本失败：{exc}")
            return
        records: list[StrategyTradeLedgerRecord] = []
        raw_records = snapshot.get("records", [])
        if isinstance(raw_records, list):
            for item in raw_records:
                if not isinstance(item, dict):
                    continue
                record = self._trade_ledger_record_from_payload(item)
                if record is not None:
                    records.append(record)
        records_changed = self._backfill_strategy_group_ids_from_history(records)
        deduped_records = self._dedupe_strategy_trade_ledger_records(records)
        self._strategy_trade_ledger_records = deduped_records
        self._strategy_trade_ledger_by_id = {record.record_id: record for record in self._strategy_trade_ledger_records}
        if records_changed or len(deduped_records) != len(records):
            self._save_strategy_trade_ledger_records()
        if len(deduped_records) != len(records):
            self._enqueue_log(
                "策略交易账本已去重"
                f" | 清理重复记录={len(records) - len(deduped_records)}"
                " | 已优先保留原始结算数据"
            )
        self._rebuild_history_financials_from_trade_ledger()
        self._start_historical_manual_close_repair()

    def _start_historical_manual_close_repair(self) -> None:
        """One-time startup repair for old, already-stopped manual closes.

        Live recovery handles an in-flight manual close.  Once that session has
        already been archived, only its log remains and the normal offline
        backfill cannot repair it when bounded local history has evicted the
        order.  This worker scans those logs and uses the exact recorded
        ``ordId`` once per missing close.
        """
        if getattr(self, "_historical_manual_close_repair_started", False):
            return
        self._historical_manual_close_repair_started = True
        # This is a startup recovery for sessions that were active when the
        # app last closed.  Do not scan archived history on machines with no
        # recoverable strategy sessions (for example, a clean test machine).
        if not getattr(self, "_recoverable_strategy_sessions", {}):
            return
        history_records = list(getattr(self, "_strategy_history_records", []))
        known_exit_orders = {
            (str(record.session_id or "").strip(), str(record.exit_order_id or "").strip())
            for record in getattr(self, "_strategy_trade_ledger_records", [])
            if str(record.session_id or "").strip() and str(record.exit_order_id or "").strip()
        }
        api_names = dict.fromkeys(str(record.api_name or "").strip() for record in history_records)
        credential_by_api = {name: self._credentials_for_profile_or_none(name) for name in api_names if name}
        threading.Thread(
            target=self._historical_manual_close_repair_worker,
            args=(history_records, known_exit_orders, credential_by_api),
            daemon=True,
        ).start()

    def _historical_manual_close_repair_worker(
        self,
        history_records: list[StrategyHistoryRecord],
        known_exit_orders: set[tuple[str, str]],
        credential_by_api: dict[str, Credentials | None],
    ) -> None:
        from okx_quant.strategy_trade_ledger_backfill import (
            backfill_strategy_trade_ledger,
            index_session_logs,
            parse_trade_rounds_for_history_record,
        )
        from okx_quant.app_paths import state_dir_path

        repaired_count = 0
        queried_count = 0
        skipped_count = 0
        notes: list[str] = []
        cache_rows: dict[tuple[str, str], list[dict[str, object]]] = {}
        cache_order_ids: dict[tuple[str, str], set[str]] = {}
        strategy_ids: set[str] = set()
        try:
            state_dir = state_dir_path()
            log_index = index_session_logs(state_dir)
            for history in history_records:
                if queried_count >= 20:
                    notes.append("待回补人工平仓超过 20 笔，本次仅处理前 20 笔。")
                    break
                api_name = str(history.api_name or "").strip()
                config = _deserialize_strategy_config_snapshot(history.config_snapshot)
                if not api_name or config is None:
                    continue
                history_payload = {
                    "record_id": history.record_id,
                    "session_id": history.session_id,
                    "api_name": api_name,
                    "strategy_id": history.strategy_id,
                    "strategy_name": history.strategy_name,
                    "symbol": history.symbol,
                    "direction_label": history.direction_label,
                    "run_mode_label": history.run_mode_label,
                    "started_at": history.started_at.isoformat(timespec="seconds"),
                    "log_file_path": history.log_file_path,
                    "config_snapshot": history.config_snapshot,
                }
                rounds = parse_trade_rounds_for_history_record(
                    history_payload,
                    state_dir=state_dir,
                    log_index=log_index,
                )
                for round_info in rounds:
                    exit_order_id = str(round_info.exit_order_id or "").strip()
                    if (
                        round_info.close_reason != "人工平仓"
                        or not exit_order_id
                        or (history.session_id, exit_order_id) in known_exit_orders
                    ):
                        continue
                    credentials = credential_by_api.get(api_name)
                    if credentials is None:
                        skipped_count += 1
                        notes.append(f"会话={history.session_id} | 无可用 API 凭证，未核验 ordId={exit_order_id}")
                        continue
                    queried_count += 1
                    try:
                        status = self.client.get_order(
                            credentials,
                            config,
                            inst_id=(round_info.symbol or history.symbol).strip().upper(),
                            ord_id=exit_order_id,
                        )
                    except Exception as exc:
                        skipped_count += 1
                        notes.append(
                            f"会话={history.session_id} | ordId={exit_order_id} 定向查询失败：{_format_network_error_message(str(exc))}"
                        )
                        continue
                    filled_size = status.filled_size or Decimal("0")
                    if str(status.state or "").strip().lower() != "filled" and filled_size <= 0:
                        skipped_count += 1
                        notes.append(f"会话={history.session_id} | ordId={exit_order_id} 未确认成交，未记账")
                        continue
                    environment = str(config.environment or "live").strip().lower() or "live"
                    scope = (api_name, environment)
                    if scope not in cache_rows:
                        rows = load_history_cache_records("orders", api_name, environment)
                        cache_rows[scope] = list(rows)
                        cache_order_ids[scope] = {
                            str(item.get("order_id") or item.get("ordId") or "").strip()
                            for item in rows
                            if isinstance(item, dict)
                        }
                    raw = status.raw if isinstance(status.raw, dict) else {}
                    order_row = {
                        "api_name": api_name,
                        "source_kind": "manual_close_repair",
                        "source_label": "人工平仓定向核验",
                        "created_time": raw.get("cTime") or raw.get("uTime") or int(datetime.now().timestamp() * 1000),
                        "update_time": raw.get("uTime") or raw.get("fillTime") or raw.get("cTime") or int(datetime.now().timestamp() * 1000),
                        "inst_id": (round_info.symbol or history.symbol).strip().upper(),
                        "inst_type": infer_inst_type((round_info.symbol or history.symbol).strip().upper()),
                        "side": status.side or raw.get("side") or "",
                        "pos_side": raw.get("posSide") or "",
                        "td_mode": raw.get("tdMode") or "",
                        "ord_type": status.ord_type or raw.get("ordType") or "",
                        "state": status.state or "",
                        "price": str(status.price) if status.price is not None else "",
                        "size": str(status.size) if status.size is not None else "",
                        "filled_size": str(status.filled_size) if status.filled_size is not None else "",
                        "avg_price": str(status.avg_price) if status.avg_price is not None else "",
                        "order_id": str(status.ord_id or exit_order_id),
                        "client_order_id": raw.get("clOrdId") or "",
                        "fee": raw.get("fee") or raw.get("fillFee") or "",
                        "pnl": raw.get("pnl") or raw.get("fillPnl") or "",
                        "raw": raw,
                    }
                    if exit_order_id in cache_order_ids[scope]:
                        cache_rows[scope] = [
                            order_row
                            if str(item.get("order_id") or item.get("ordId") or "").strip() == exit_order_id
                            else item
                            for item in cache_rows[scope]
                        ]
                    else:
                        cache_rows[scope].append(order_row)
                        cache_order_ids[scope].add(exit_order_id)
                    repaired_count += 1
                    strategy_ids.add(str(history.strategy_id or "").strip())

            for (api_name, environment), rows in cache_rows.items():
                save_history_cache_records("orders", api_name, environment, rows)
            backfill_result = backfill_strategy_trade_ledger(
                strategy_ids=tuple(sorted(item for item in strategy_ids if item)),
                write=bool(strategy_ids),
            ) if strategy_ids else None
            if backfill_result is not None:
                repaired_count = backfill_result.added_record_count
        except Exception as exc:
            notes.append(f"历史人工平仓回补异常：{_format_network_error_message(str(exc))}")
        UiStrategySessionsMixin._schedule_historical_manual_close_repair_finish(
            self,
            queried_count,
            repaired_count,
            skipped_count,
            notes,
        )

    def _schedule_historical_manual_close_repair_finish(
        self,
        queried_count: int,
        repaired_count: int,
        skipped_count: int,
        notes: list[str],
    ) -> None:
        """Post the repair result only while the Tk interpreter is alive."""
        root = getattr(self, "root", None)
        if root is None:
            return
        callback = lambda: self._finish_historical_manual_close_repair(
            queried_count,
            repaired_count,
            skipped_count,
            notes,
        )
        try:
            if hasattr(root, "winfo_exists") and not root.winfo_exists():
                return
            root.after(0, callback)
        except (RuntimeError, TclError):
            # The worker can finish after the window has begun shutting down.
            # There is no UI result to deliver in that state.
            return

    def _finish_historical_manual_close_repair(
        self,
        queried_count: int,
        repaired_count: int,
        skipped_count: int,
        notes: list[str],
    ) -> None:
        if repaired_count:
            self._load_strategy_history()
            self._load_strategy_trade_ledger()
            self._enqueue_log(
                "历史人工平仓回补完成"
                f" | 定向核验={queried_count} | 新增账本={repaired_count} | 未确认/失败={skipped_count}"
            )
        elif queried_count or skipped_count:
            self._enqueue_log(
                "历史人工平仓回补未新增账本"
                f" | 定向核验={queried_count} | 未确认/失败={skipped_count}"
            )
        for note in notes[:5]:
            self._enqueue_log(f"历史人工平仓回补 | {note}")

    def _backfill_strategy_group_ids_from_history(
        self,
        records: list[StrategyTradeLedgerRecord],
    ) -> bool:
        """Attach legacy ledger rows to the stable group stored on their session."""
        history_by_id = {
            record.record_id: record
            for record in self._strategy_history_records
        }
        changed = False
        for record in records:
            if record.strategy_group_id:
                continue
            history = history_by_id.get(record.history_record_id)
            if history is None or not history.strategy_group_id:
                continue
            record.strategy_group_id = history.strategy_group_id
            changed = True
        return changed

    @staticmethod
    def _strategy_trade_ledger_business_key(record: StrategyTradeLedgerRecord) -> tuple[str, ...]:
        round_id = str(record.round_id or "").strip()
        if round_id:
            return ("round", str(record.session_id or "").strip(), round_id)
        return (
            "legacy",
            str(record.session_id or "").strip(),
            str(record.symbol or "").strip().upper(),
            record.opened_at.isoformat(timespec="seconds") if record.opened_at is not None else "",
            record.closed_at.isoformat(timespec="seconds"),
            str(record.entry_order_id or "").strip(),
            str(record.exit_order_id or "").strip(),
            str(record.protective_algo_id or "").strip(),
            format(record.size, "f") if record.size is not None else "",
            format(record.entry_price, "f") if record.entry_price is not None else "",
            format(record.exit_price, "f") if record.exit_price is not None else "",
        )

    @staticmethod
    def _strategy_trade_ledger_link_keys(record: StrategyTradeLedgerRecord) -> set[tuple[str, ...]]:
        """Return IDs that identify one trade across native and log backfill rows.

        A native settlement has a round ID, while a recovered old log normally
        does not.  They can nevertheless be the same trade because OKX's entry
        or exit order ID is shared.  A recovery session may have a different
        session ID from the original strategy session, so the exchange scope
        (API/environment/instrument) is used instead of the local session ID.
        Keep this separate from the primary key so legacy rows with no usable
        exchange IDs still retain their old behavior.
        """
        api_name = str(record.api_name or "").strip()
        environment = str(record.environment or "").strip().lower()
        symbol = str(record.symbol or "").strip().upper()
        if not (api_name or environment or symbol):
            return set()
        scope = (api_name, environment, symbol)
        keys: set[tuple[str, ...]] = set()
        entry_order_id = str(record.entry_order_id or "").strip()
        exit_order_id = str(record.exit_order_id or "").strip()
        entry_client_order_id = str(record.entry_client_order_id or "").strip()
        protective_algo_id = str(record.protective_algo_id or "").strip()
        protective_algo_cl_ord_id = str(record.protective_algo_cl_ord_id or "").strip()
        if entry_order_id:
            keys.add(("entry_order", *scope, entry_order_id))
        if exit_order_id:
            keys.add(("exit_order", *scope, exit_order_id))
        if entry_client_order_id:
            keys.add(("entry_client_order", *scope, entry_client_order_id))
        if protective_algo_id:
            keys.add(("protective_algo", *scope, protective_algo_id))
        if protective_algo_cl_ord_id:
            keys.add(("protective_algo_client", *scope, protective_algo_cl_ord_id))
        return keys

    @classmethod
    def _strategy_trade_ledger_same_trade(
        cls,
        left: StrategyTradeLedgerRecord,
        right: StrategyTradeLedgerRecord,
    ) -> bool:
        if cls._strategy_trade_ledger_business_key(left) == cls._strategy_trade_ledger_business_key(right):
            return True
        return bool(
            cls._strategy_trade_ledger_link_keys(left)
            & cls._strategy_trade_ledger_link_keys(right)
        )

    @staticmethod
    def _strategy_trade_ledger_record_quality(record: StrategyTradeLedgerRecord) -> int:
        """Prefer native settlement rows over approximate log-only recovery."""
        score = 0
        if str(record.round_id or "").strip():
            score += 100
        if "回补自会话日志" not in str(record.summary_note or ""):
            score += 20
        if str(record.entry_order_id or "").strip():
            score += 5
        if str(record.exit_order_id or "").strip():
            score += 5
        if record.entry_fee is not None and record.exit_fee is not None:
            score += 3
        if record.funding_fee is not None:
            score += 2
        return score

    def _dedupe_strategy_trade_ledger_records(
        self,
        records: list[StrategyTradeLedgerRecord],
    ) -> list[StrategyTradeLedgerRecord]:
        def keys(row: StrategyTradeLedgerRecord) -> set[tuple[str, ...]]:
            result = UiStrategySessionsMixin._strategy_trade_ledger_link_keys(row)
            result.add(UiStrategySessionsMixin._strategy_trade_ledger_business_key(row))
            return result

        deduped: list[StrategyTradeLedgerRecord] = []
        # A replacement may share a different order with another row. Preserve
        # the old first-match rule, and remove keys of the superseded row.
        by_key: dict[tuple[str, ...], set[int]] = {}
        for record in records:
            record_keys = keys(record)
            index = min((i for key in record_keys for i in by_key.get(key, ())), default=None)
            if index is None:
                index = len(deduped)
                deduped.append(record)
            else:
                existing = deduped[index]
                if self._strategy_trade_ledger_record_quality(record) < self._strategy_trade_ledger_record_quality(existing):
                    continue
                for key in keys(existing):
                    by_key[key].remove(index)
                    if not by_key[key]:
                        del by_key[key]
                deduped[index] = record
            for key in record_keys:
                by_key.setdefault(key, set()).add(index)
        deduped.sort(
            key=lambda item: (item.closed_at.isoformat(timespec="seconds"), item.record_id),
            reverse=True,
        )
        return deduped

    def _next_strategy_trade_ledger_record_id(self, session: StrategySession, round_id: str, closed_at: datetime) -> str:
        normalized_round_id = str(round_id or "").strip()
        if normalized_round_id:
            return normalized_round_id
        base = f"{closed_at.strftime('%Y%m%d%H%M%S%f')}-{session.session_id}"
        record_id = base
        suffix = 2
        while record_id in self._strategy_trade_ledger_by_id:
            record_id = f"{base}-{suffix}"
            suffix += 1
        return record_id

    def _upsert_strategy_trade_ledger_record(self, record: StrategyTradeLedgerRecord) -> None:
        existing = self._strategy_trade_ledger_by_id.get(record.record_id)
        replaced_by_business_key = False
        if existing is None:
            for index, item in enumerate(self._strategy_trade_ledger_records):
                if not self._strategy_trade_ledger_same_trade(item, record):
                    continue
                existing = item
                self._strategy_trade_ledger_by_id.pop(item.record_id, None)
                self._strategy_trade_ledger_records[index] = record
                replaced_by_business_key = True
                break
        self._strategy_trade_ledger_by_id[record.record_id] = record
        if existing is None:
            self._strategy_trade_ledger_records.append(record)
        elif not replaced_by_business_key:
            for index, item in enumerate(self._strategy_trade_ledger_records):
                if item.record_id == record.record_id:
                    self._strategy_trade_ledger_records[index] = record
                    break
        self._save_strategy_trade_ledger_records()

    def _apply_financial_totals(self, target: StrategySession | StrategyHistoryRecord, records: list[StrategyTradeLedgerRecord]) -> None:
        target.trade_count = len(records)
        target.win_count = sum(1 for item in records if (item.net_pnl or Decimal("0")) > 0)
        target.gross_pnl_total = sum(((item.gross_pnl or Decimal("0")) for item in records), Decimal("0"))
        target.fee_total = sum(
            (((item.entry_fee or Decimal("0")) + (item.exit_fee or Decimal("0"))) for item in records),
            Decimal("0"),
        )
        target.funding_total = sum(((item.funding_fee or Decimal("0")) for item in records), Decimal("0"))
        target.net_pnl_total = sum(((item.net_pnl or Decimal("0")) for item in records), Decimal("0"))
        target.last_net_pnl = records[0].net_pnl if records else None
        target.last_close_reason = records[0].close_reason if records else ""

    def _rebuild_history_financials_from_trade_ledger(self) -> None:
        grouped: dict[str, list[StrategyTradeLedgerRecord]] = {}
        for record in self._strategy_trade_ledger_records:
            key = record.history_record_id.strip()
            if not key:
                continue
            grouped.setdefault(key, []).append(record)
        changed = False
        for record in self._strategy_history_records:
            matched = grouped.get(record.record_id, [])
            previous = (
                record.trade_count,
                record.win_count,
                record.gross_pnl_total,
                record.fee_total,
                record.funding_total,
                record.net_pnl_total,
                record.last_net_pnl,
                record.last_close_reason,
            )
            self._apply_financial_totals(record, matched)
            current = (
                record.trade_count,
                record.win_count,
                record.gross_pnl_total,
                record.fee_total,
                record.funding_total,
                record.net_pnl_total,
                record.last_net_pnl,
                record.last_close_reason,
            )
            if current != previous:
                record.updated_at = datetime.now()
                changed = True
        if changed:
            self._save_strategy_history_records()

    def _refresh_session_financials_from_trade_ledger(self, session: StrategySession) -> None:
        if session.history_record_id:
            matched = [
                record
                for record in self._strategy_trade_ledger_records
                if record.history_record_id == session.history_record_id
            ]
        else:
            matched = [record for record in self._strategy_trade_ledger_records if record.session_id == session.session_id]
        self._apply_financial_totals(session, matched)
        self._upsert_session_row(session)
        self._refresh_selected_session_details()
        self._sync_strategy_history_from_session(session)

    def _load_strategy_history(self) -> None:
        try:
            snapshot = load_strategy_history_snapshot()
        except Exception as exc:
            self._enqueue_log(f"读取策略历史失败：{exc}")
            return
        records: list[StrategyHistoryRecord] = []
        raw_records = snapshot.get("records", [])
        if isinstance(raw_records, list):
            for item in raw_records:
                if not isinstance(item, dict):
                    continue
                record = self._history_record_from_payload(item)
                if record is not None:
                    records.append(record)
        self._strategy_history_records = records
        self._strategy_history_by_id = {record.record_id: record for record in records}
        for record in records:
            self._update_session_counter_from_session_id(record.session_id)
        recoverable_count, abnormal_count = self._mark_unfinished_strategy_history_records()
        if recoverable_count:
            self._enqueue_log(f"检测到 {recoverable_count} 条可恢复历史策略，已标记为待恢复。")
        if abnormal_count:
            self._enqueue_log(f"检测到 {abnormal_count} 条未正常结束的历史策略，已自动标记为异常结束。")

    def _mark_unfinished_strategy_history_records(self) -> tuple[int, int]:
        recovered_at = datetime.now()
        recoverable_count = 0
        abnormal_count = 0
        for record in self._strategy_history_records:
            if record.status not in {"运行中", "停止中"}:
                continue
            if record.session_id in self._recoverable_strategy_sessions:
                record.status = "待恢复"
                if not record.ended_reason:
                    record.ended_reason = "应用关闭后待恢复接管"
                recoverable_count += 1
            else:
                record.status = "异常结束"
                if not record.ended_reason:
                    record.ended_reason = "应用异常退出"
                abnormal_count += 1
            if record.stopped_at is None:
                record.stopped_at = recovered_at
            record.updated_at = recovered_at
        if recoverable_count or abnormal_count:
            self._save_strategy_history_records()
        return recoverable_count, abnormal_count

    def _next_strategy_history_record_id(self, session: StrategySession) -> str:
        base = f"{session.started_at.strftime('%Y%m%d%H%M%S%f')}-{session.session_id}"
        record_id = base
        suffix = 2
        while record_id in self._strategy_history_by_id:
            record_id = f"{base}-{suffix}"
            suffix += 1
        return record_id

    def _build_strategy_history_record(self, session: StrategySession) -> StrategyHistoryRecord:
        record_id = session.history_record_id or self._next_strategy_history_record_id(session)
        return StrategyHistoryRecord(
            record_id=record_id,
            session_id=session.session_id,
            api_name=session.api_name,
            strategy_id=session.strategy_id,
            strategy_name=session.strategy_name,
            symbol=session.symbol,
            direction_label=session.direction_label,
            run_mode_label=session.run_mode_label,
            status=session.status,
            started_at=session.started_at,
            stopped_at=session.stopped_at,
            ended_reason=session.ended_reason,
            log_file_path=str(session.log_file_path) if session.log_file_path is not None else "",
            updated_at=datetime.now(),
            config_snapshot=_serialize_strategy_config_snapshot(session.config),
            trade_count=session.trade_count,
            win_count=session.win_count,
            gross_pnl_total=session.gross_pnl_total,
            fee_total=session.fee_total,
            funding_total=session.funding_total,
            net_pnl_total=session.net_pnl_total,
            last_net_pnl=session.last_net_pnl,
            last_close_reason=session.last_close_reason,
            strategy_group_id=str(getattr(session, "strategy_group_id", "") or ""),
        )

    def _upsert_strategy_history_record(self, record: StrategyHistoryRecord) -> None:
        existing = self._strategy_history_by_id.get(record.record_id)
        self._strategy_history_by_id[record.record_id] = record
        if existing is None:
            self._strategy_history_records.append(record)
        else:
            for index, item in enumerate(self._strategy_history_records):
                if item.record_id == record.record_id:
                    self._strategy_history_records[index] = record
                    break
        self._save_strategy_history_records()
        self._render_strategy_history_view()

    def _record_strategy_session_started(self, session: StrategySession) -> None:
        record = self._build_strategy_history_record(session)
        session.history_record_id = record.record_id
        self._upsert_strategy_history_record(record)

    def _sync_strategy_history_from_session(self, session: StrategySession) -> None:
        if not session.history_record_id:
            return
        record = self._strategy_history_by_id.get(session.history_record_id)
        if record is None:
            self._record_strategy_session_started(session)
            return
        desired_snapshot = _serialize_strategy_config_snapshot(session.config)
        changed = False
        for attr, desired in (
            ("session_id", session.session_id),
            ("api_name", session.api_name),
            ("strategy_id", session.strategy_id),
            ("strategy_name", session.strategy_name),
            ("symbol", session.symbol),
            ("direction_label", session.direction_label),
            ("run_mode_label", session.run_mode_label),
            ("status", session.status),
            ("started_at", session.started_at),
            ("stopped_at", session.stopped_at),
            ("ended_reason", session.ended_reason),
            ("log_file_path", str(session.log_file_path) if session.log_file_path is not None else ""),
            ("trade_count", session.trade_count),
            ("win_count", session.win_count),
            ("gross_pnl_total", session.gross_pnl_total),
            ("fee_total", session.fee_total),
            ("funding_total", session.funding_total),
            ("net_pnl_total", session.net_pnl_total),
            ("last_net_pnl", session.last_net_pnl),
            ("last_close_reason", session.last_close_reason),
            ("strategy_group_id", str(getattr(session, "strategy_group_id", "") or "")),
        ):
            if getattr(record, attr) != desired:
                setattr(record, attr, desired)
                changed = True
        if record.config_snapshot != desired_snapshot:
            record.config_snapshot = desired_snapshot
            changed = True
        if not changed:
            return
        record.updated_at = datetime.now()
        self._upsert_strategy_history_record(record)

    def open_strategy_history_window(self) -> None:
        if self._strategy_history_window is not None and _widget_exists(self._strategy_history_window):
            self._strategy_history_window.focus_force()
            self._render_strategy_history_view()
            return

        window = Toplevel(self.root)
        apply_window_icon(window)
        window.title("历史策略")
        apply_adaptive_window_geometry(
            window,
            width_ratio=0.76,
            height_ratio=0.72,
            min_width=1080,
            min_height=640,
            max_width=1680,
            max_height=1080,
        )
        self._strategy_history_window = window
        window.protocol("WM_DELETE_WINDOW", self._close_strategy_history_window)

        container = ttk.Frame(window, padding=12)
        container.pack(fill="both", expand=True)
        container.columnconfigure(0, weight=1)
        container.rowconfigure(2, weight=1)
        container.rowconfigure(3, weight=1)

        header = ttk.Frame(container)
        header.grid(row=0, column=0, sticky="ew", pady=(0, 10))
        header.columnconfigure(0, weight=1)
        ttk.Label(
            header,
            text=f"历史策略会永久保存到：{strategy_history_file_path()}",
            justify="left",
        ).grid(row=0, column=0, sticky="w")
        action_row = ttk.Frame(header)
        action_row.grid(row=0, column=1, sticky="e")
        ttk.Button(action_row, text="删除选中", command=self.delete_selected_strategy_history_record).grid(
            row=0, column=0, padx=(0, 6)
        )
        ttk.Button(action_row, text="清空历史", command=self.clear_strategy_history_records).grid(
            row=0, column=1, padx=(0, 6)
        )
        ttk.Button(action_row, text="打开日志", command=self.open_selected_strategy_history_log).grid(
            row=0, column=2, padx=(0, 6)
        )
        ttk.Button(action_row, text="复制日志路径", command=self.copy_selected_strategy_history_log_path).grid(
            row=0, column=3, padx=(0, 6)
        )
        ttk.Button(action_row, text="刷新", command=self._render_strategy_history_view).grid(
            row=0, column=4, padx=(0, 6)
        )
        ttk.Button(action_row, text="关闭", command=self._close_strategy_history_window).grid(row=0, column=5)

        filter_frame = ttk.LabelFrame(container, text="筛选条件", padding=12)
        filter_frame.grid(row=1, column=0, sticky="ew", pady=(0, 10))
        for column in range(8):
            filter_frame.columnconfigure(column, weight=1 if column % 2 == 1 else 0)

        ttk.Label(filter_frame, text="API").grid(row=0, column=0, sticky="w")
        self._strategy_history_api_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_history_api_filter,
            state="readonly",
            width=14,
        )
        self._strategy_history_api_combo.grid(row=0, column=1, sticky="ew", padx=(6, 12))

        ttk.Label(filter_frame, text="策略").grid(row=0, column=2, sticky="w")
        self._strategy_history_strategy_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_history_strategy_filter,
            state="readonly",
            width=20,
        )
        self._strategy_history_strategy_combo.grid(row=0, column=3, sticky="ew", padx=(6, 12))

        ttk.Label(filter_frame, text="标的").grid(row=0, column=4, sticky="w")
        self._strategy_history_symbol_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_history_symbol_filter,
            state="readonly",
            width=18,
        )
        self._strategy_history_symbol_combo.grid(row=0, column=5, sticky="ew", padx=(6, 12))

        ttk.Label(filter_frame, text="方向").grid(row=0, column=6, sticky="w")
        self._strategy_history_direction_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_history_direction_filter,
            state="readonly",
            width=14,
        )
        self._strategy_history_direction_combo.grid(row=0, column=7, sticky="ew", padx=(6, 0))

        ttk.Label(filter_frame, text="模式").grid(row=1, column=0, sticky="w", pady=(8, 0))
        self._strategy_history_mode_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_history_mode_filter,
            state="readonly",
            width=14,
        )
        self._strategy_history_mode_combo.grid(row=1, column=1, sticky="ew", padx=(6, 12), pady=(8, 0))

        ttk.Label(filter_frame, text="净盈亏").grid(row=1, column=2, sticky="w", pady=(8, 0))
        self._strategy_history_pnl_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_history_pnl_filter,
            state="readonly",
            width=14,
        )
        self._strategy_history_pnl_combo.grid(row=1, column=3, sticky="ew", padx=(6, 12), pady=(8, 0))

        ttk.Label(filter_frame, text="状态").grid(row=1, column=4, sticky="w", pady=(8, 0))
        self._strategy_history_status_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_history_status_filter,
            state="readonly",
            width=18,
        )
        self._strategy_history_status_combo.grid(row=1, column=5, sticky="ew", padx=(6, 12), pady=(8, 0))

        ttk.Label(filter_frame, text="排序：点击表头切换升序 / 降序").grid(
            row=1,
            column=6,
            sticky="w",
            pady=(8, 0),
        )
        ttk.Button(filter_frame, text="重置筛选", command=self._reset_strategy_history_filters).grid(
            row=1,
            column=7,
            sticky="e",
            pady=(8, 0),
        )

        for combo in (
            self._strategy_history_api_combo,
            self._strategy_history_strategy_combo,
            self._strategy_history_symbol_combo,
            self._strategy_history_direction_combo,
            self._strategy_history_mode_combo,
            self._strategy_history_pnl_combo,
            self._strategy_history_status_combo,
        ):
            combo.bind("<<ComboboxSelected>>", self._on_strategy_history_filter_changed)

        list_frame = ttk.LabelFrame(container, text="历史策略列表", padding=12)
        list_frame.grid(row=2, column=0, sticky="nsew")
        list_frame.columnconfigure(0, weight=1)
        list_frame.rowconfigure(0, weight=1)

        self._strategy_history_tree = ttk.Treeview(
            list_frame,
            columns=("session", "api", "strategy", "symbol", "direction", "mode", "pnl", "status", "started", "stopped"),
            show="headings",
            selectmode="browse",
        )
        tree = self._strategy_history_tree
        self._refresh_strategy_history_tree_headings()
        tree.column("session", width=76, anchor="center")
        tree.column("api", width=88, anchor="center")
        tree.column("strategy", width=138, anchor="w")
        tree.column("symbol", width=178, anchor="w")
        tree.column("direction", width=82, anchor="center")
        tree.column("mode", width=102, anchor="center")
        tree.column("pnl", width=110, anchor="e")
        tree.column("status", width=92, anchor="center")
        tree.column("started", width=150, anchor="center")
        tree.column("stopped", width=150, anchor="center")
        tree.grid(row=0, column=0, sticky="nsew")
        tree.bind("<<TreeviewSelect>>", self._on_strategy_history_selected)
        tree.bind("<Double-1>", self._on_strategy_history_tree_double_click)
        tree.bind("<Motion>", self._on_strategy_history_tree_hover)
        tree.bind("<Leave>", self._on_strategy_history_tree_hover_leave)
        history_scroll = ttk.Scrollbar(list_frame, orient="vertical", command=tree.yview)
        history_scroll.grid(row=0, column=1, sticky="ns")
        tree.configure(yscrollcommand=history_scroll.set)

        detail_frame = ttk.LabelFrame(container, text="选中历史记录详情", padding=12)
        detail_frame.grid(row=3, column=0, sticky="nsew", pady=(10, 0))
        detail_frame.columnconfigure(0, weight=1)
        detail_frame.rowconfigure(0, weight=1)

        self._strategy_history_detail = Text(
            detail_frame,
            height=12,
            wrap="word",
            font=("Microsoft YaHei UI", 10),
            relief="flat",
        )
        self._strategy_history_detail.grid(row=0, column=0, sticky="nsew")
        detail_scroll = ttk.Scrollbar(detail_frame, orient="vertical", command=self._strategy_history_detail.yview)
        detail_scroll.grid(row=0, column=1, sticky="ns")
        self._strategy_history_detail.configure(yscrollcommand=detail_scroll.set)
        self._set_readonly_text(self._strategy_history_detail, self.strategy_history_text.get())
        self._render_strategy_history_view()

    def _close_strategy_history_window(self) -> None:
        if self._strategy_history_window is not None and _widget_exists(self._strategy_history_window):
            self._strategy_history_window.destroy()
        self._strategy_history_window = None
        self._strategy_history_tree = None
        self._strategy_history_detail = None
        self._strategy_history_selected_record_id = None
        self._strategy_history_api_combo = None
        self._strategy_history_strategy_combo = None
        self._strategy_history_symbol_combo = None
        self._strategy_history_direction_combo = None
        self._strategy_history_mode_combo = None
        self._strategy_history_pnl_combo = None
        self._strategy_history_status_combo = None

    def _current_strategy_history_filters(self) -> StrategyHistoryFilters:
        return StrategyHistoryFilters(
            api_name=_strategy_book_filter_normalized(
                self.strategy_history_api_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_API,
            ),
            strategy_name=_strategy_book_filter_normalized(
                self.strategy_history_strategy_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_STRATEGY,
            ),
            symbol=_strategy_book_filter_normalized(
                self.strategy_history_symbol_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_SYMBOL,
            ),
            direction_label=_strategy_book_filter_normalized(
                self.strategy_history_direction_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_DIRECTION,
            ),
            run_mode_label=_strategy_book_filter_normalized(
                self.strategy_history_mode_filter.get(),
                STRATEGY_HISTORY_FILTER_ALL_MODE,
            ),
            pnl_bucket=_strategy_book_filter_normalized(
                self.strategy_history_pnl_filter.get(),
                STRATEGY_HISTORY_FILTER_ALL_PNL,
            ),
            status=_strategy_book_filter_normalized(
                self.strategy_history_status_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_STATUS,
            ),
        )

    def _reset_strategy_history_filters(self) -> None:
        self.strategy_history_api_filter.set(STRATEGY_BOOK_FILTER_ALL_API)
        self.strategy_history_strategy_filter.set(STRATEGY_BOOK_FILTER_ALL_STRATEGY)
        self.strategy_history_symbol_filter.set(STRATEGY_BOOK_FILTER_ALL_SYMBOL)
        self.strategy_history_direction_filter.set(STRATEGY_BOOK_FILTER_ALL_DIRECTION)
        self.strategy_history_mode_filter.set(STRATEGY_HISTORY_FILTER_ALL_MODE)
        self.strategy_history_pnl_filter.set(STRATEGY_HISTORY_FILTER_ALL_PNL)
        self.strategy_history_status_filter.set(STRATEGY_BOOK_FILTER_ALL_STATUS)
        self._render_strategy_history_view()

    def _on_strategy_history_filter_changed(self, *_: object) -> None:
        self._render_strategy_history_view()

    def _refresh_strategy_history_filter_controls(self) -> None:
        options = _build_strategy_history_filter_options(self._strategy_history_records)
        control_specs = (
            (
                self._strategy_history_api_combo,
                self.strategy_history_api_filter,
                options["api_name"],
                STRATEGY_BOOK_FILTER_ALL_API,
            ),
            (
                self._strategy_history_strategy_combo,
                self.strategy_history_strategy_filter,
                options["strategy_name"],
                STRATEGY_BOOK_FILTER_ALL_STRATEGY,
            ),
            (
                self._strategy_history_symbol_combo,
                self.strategy_history_symbol_filter,
                options["symbol"],
                STRATEGY_BOOK_FILTER_ALL_SYMBOL,
            ),
            (
                self._strategy_history_direction_combo,
                self.strategy_history_direction_filter,
                options["direction_label"],
                STRATEGY_BOOK_FILTER_ALL_DIRECTION,
            ),
            (
                self._strategy_history_mode_combo,
                self.strategy_history_mode_filter,
                options["run_mode_label"],
                STRATEGY_HISTORY_FILTER_ALL_MODE,
            ),
            (
                self._strategy_history_pnl_combo,
                self.strategy_history_pnl_filter,
                options["pnl_bucket"],
                STRATEGY_HISTORY_FILTER_ALL_PNL,
            ),
            (
                self._strategy_history_status_combo,
                self.strategy_history_status_filter,
                options["status"],
                STRATEGY_BOOK_FILTER_ALL_STATUS,
            ),
        )
        for combo, variable, values, default_value in control_specs:
            if combo is None or not _widget_exists(combo):
                continue
            combo.configure(values=values)
            current_value = variable.get()
            variable.set(current_value if current_value in values else default_value)

    def _refresh_strategy_history_tree_headings(self) -> None:
        tree = self._strategy_history_tree
        if tree is None or not _widget_exists(tree):
            return
        headings = {
            "session": "会话(双击日志)",
            "api": "API",
            "strategy": "策略",
            "symbol": "标的(双击K线)",
            "direction": "方向",
            "mode": "模式",
            "pnl": "净盈亏",
            "status": "状态",
            "started": "启动时间",
            "stopped": "停止时间",
        }
        for column_id, label in headings.items():
            text = label
            if column_id == self._strategy_history_sort_column:
                text = f"{label} {'▼' if self._strategy_history_sort_descending else '▲'}"
            tree.heading(
                column_id,
                text=text,
                command=lambda value=column_id: self._on_strategy_history_sort_requested(value),
            )

    def _on_strategy_history_sort_requested(self, column_id: str) -> None:
        if self._strategy_history_sort_column == column_id:
            self._strategy_history_sort_descending = not self._strategy_history_sort_descending
        else:
            self._strategy_history_sort_column = column_id
            self._strategy_history_sort_descending = column_id not in {"session", "strategy", "symbol", "direction", "mode", "status"}
        self._render_strategy_history_view()

    @staticmethod
    def _strategy_history_sort_key(record: StrategyHistoryRecord, column_id: str) -> object:
        if column_id == "session":
            return record.session_id or ""
        if column_id == "api":
            return record.api_name or ""
        if column_id == "strategy":
            return record.strategy_name or ""
        if column_id == "symbol":
            return record.symbol or ""
        if column_id == "direction":
            return record.direction_label or ""
        if column_id == "mode":
            return record.run_mode_label or ""
        if column_id == "pnl":
            return record.net_pnl_total or Decimal("0")
        if column_id == "status":
            return record.status or ""
        if column_id == "stopped":
            return record.stopped_at or datetime.min
        return record.started_at

    def _selected_strategy_history_record(self) -> StrategyHistoryRecord | None:
        tree = self._strategy_history_tree
        if tree is None or not _widget_exists(tree):
            if self._strategy_history_selected_record_id is None:
                return None
            return self._strategy_history_by_id.get(self._strategy_history_selected_record_id)
        try:
            selection = tree.selection()
        except TclError:
            selection = ()
        if selection:
            self._strategy_history_selected_record_id = selection[0]
        if self._strategy_history_selected_record_id is None:
            return None
        return self._strategy_history_by_id.get(self._strategy_history_selected_record_id)

    def _session_by_history_record_id(self, record_id: str) -> StrategySession | None:
        for session in self.sessions.values():
            if session.history_record_id == record_id:
                return session
        return None

    def open_strategy_book_window(self) -> None:
        if self._strategy_book_window is not None and _widget_exists(self._strategy_book_window):
            self._strategy_book_window.focus_force()
            self._refresh_strategy_book_window()
            return

        window = Toplevel(self.root)
        apply_window_icon(window)
        window.title("普通量化策略总账本")
        apply_adaptive_window_geometry(
            window,
            width_ratio=0.82,
            height_ratio=0.76,
            min_width=1240,
            min_height=720,
            max_width=1780,
            max_height=1160,
        )
        self._strategy_book_window = window
        window.protocol("WM_DELETE_WINDOW", self._close_strategy_book_window)

        container = ttk.Frame(window, padding=12)
        container.pack(fill="both", expand=True)
        container.columnconfigure(0, weight=1)
        container.rowconfigure(2, weight=1)
        container.rowconfigure(3, weight=2)

        header = ttk.Frame(container)
        header.grid(row=0, column=0, sticky="ew", pady=(0, 10))
        header.columnconfigure(0, weight=1)
        ttk.Label(
            header,
            text=f"普通量化总账本来源：{strategy_trade_ledger_file_path()}",
            justify="left",
        ).grid(row=0, column=0, sticky="w")
        ttk.Label(header, textvariable=self.strategy_book_summary_text, justify="left").grid(
            row=1,
            column=0,
            sticky="w",
            pady=(6, 0),
        )
        action_row = ttk.Frame(header)
        action_row.grid(row=0, column=1, rowspan=2, sticky="e")
        ttk.Button(action_row, text="刷新", command=self._refresh_strategy_book_window).grid(row=0, column=0, padx=(0, 6))
        ttk.Button(action_row, text="关闭", command=self._close_strategy_book_window).grid(row=0, column=1)

        filter_frame = ttk.LabelFrame(container, text="筛选条件", padding=12)
        filter_frame.grid(row=1, column=0, sticky="ew", pady=(0, 10))
        for column in range(7):
            filter_frame.columnconfigure(column, weight=1 if column in {1, 3, 5} else 0)

        ttk.Label(filter_frame, text="API").grid(row=0, column=0, sticky="w")
        self._strategy_book_api_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_book_api_filter,
            state="readonly",
            width=14,
        )
        self._strategy_book_api_combo.grid(row=0, column=1, sticky="ew", padx=(6, 12))

        ttk.Label(filter_frame, text="交易员").grid(row=0, column=2, sticky="w")
        self._strategy_book_trader_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_book_trader_filter,
            state="readonly",
            width=14,
        )
        self._strategy_book_trader_combo.grid(row=0, column=3, sticky="ew", padx=(6, 12))

        ttk.Label(filter_frame, text="策略").grid(row=0, column=4, sticky="w")
        self._strategy_book_strategy_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_book_strategy_filter,
            state="readonly",
            width=20,
        )
        self._strategy_book_strategy_combo.grid(row=0, column=5, sticky="ew", padx=(6, 12))

        ttk.Label(filter_frame, text="标的").grid(row=0, column=6, sticky="w")
        self._strategy_book_symbol_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_book_symbol_filter,
            state="readonly",
            width=18,
        )
        self._strategy_book_symbol_combo.grid(row=0, column=7, sticky="ew", padx=(6, 0))

        filter_frame.columnconfigure(7, weight=1)
        ttk.Label(filter_frame, text="周期").grid(row=1, column=0, sticky="w", pady=(8, 0))
        self._strategy_book_bar_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_book_bar_filter,
            state="readonly",
            width=14,
        )
        self._strategy_book_bar_combo.grid(row=1, column=1, sticky="ew", padx=(6, 12), pady=(8, 0))

        ttk.Label(filter_frame, text="方向").grid(row=1, column=2, sticky="w", pady=(8, 0))
        self._strategy_book_direction_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_book_direction_filter,
            state="readonly",
            width=14,
        )
        self._strategy_book_direction_combo.grid(row=1, column=3, sticky="ew", padx=(6, 12), pady=(8, 0))

        ttk.Label(filter_frame, text="状态").grid(row=1, column=4, sticky="w", pady=(8, 0))
        self._strategy_book_status_combo = ttk.Combobox(
            filter_frame,
            textvariable=self.strategy_book_status_filter,
            state="readonly",
            width=20,
        )
        self._strategy_book_status_combo.grid(row=1, column=5, sticky="ew", padx=(6, 12), pady=(8, 0))

        ttk.Button(filter_frame, text="重置筛选", command=self._reset_strategy_book_filters).grid(
            row=1,
            column=7,
            sticky="e",
            pady=(8, 0),
        )

        for combo in (
            self._strategy_book_api_combo,
            self._strategy_book_trader_combo,
            self._strategy_book_strategy_combo,
            self._strategy_book_symbol_combo,
            self._strategy_book_bar_combo,
            self._strategy_book_direction_combo,
            self._strategy_book_status_combo,
        ):
            combo.bind("<<ComboboxSelected>>", self._on_strategy_book_filter_changed)

        summary_frame = ttk.LabelFrame(container, text="策略汇总", padding=12)
        summary_frame.grid(row=2, column=0, sticky="nsew")
        summary_frame.columnconfigure(0, weight=1)
        summary_frame.rowconfigure(0, weight=1)
        self._strategy_book_group_tree = ttk.Treeview(
            summary_frame,
            columns=(
                "api",
                "trader",
                "strategy",
                "symbol",
                "bar",
                "direction",
                "status",
                "trades",
                "wins",
                "losses",
                "rate",
                "gross",
                "fee",
                "funding",
                "net",
                "closed",
            ),
            show="headings",
            selectmode="browse",
        )
        group_tree = self._strategy_book_group_tree
        group_tree.heading("api", text="API")
        group_tree.heading("trader", text="交易员(双击打开)")
        group_tree.heading("strategy", text="策略")
        group_tree.heading("symbol", text="标的(双击K线)")
        group_tree.heading("bar", text="周期")
        group_tree.heading("direction", text="方向")
        group_tree.heading("status", text="状态")
        group_tree.heading("trades", text="平仓单")
        group_tree.heading("wins", text="盈利")
        group_tree.heading("losses", text="亏损")
        group_tree.heading("rate", text="胜率")
        group_tree.heading("gross", text="毛盈亏")
        group_tree.heading("fee", text="手续费")
        group_tree.heading("funding", text="资金费")
        group_tree.heading("net", text="净盈亏")
        group_tree.heading("closed", text="最近平仓")
        group_tree.column("api", width=84, anchor="center")
        group_tree.column("trader", width=92, anchor="center")
        group_tree.column("strategy", width=150, anchor="w")
        group_tree.column("symbol", width=170, anchor="w")
        group_tree.column("bar", width=68, anchor="center")
        group_tree.column("direction", width=82, anchor="center")
        group_tree.column("status", width=92, anchor="center")
        group_tree.column("trades", width=72, anchor="center")
        group_tree.column("wins", width=66, anchor="center")
        group_tree.column("losses", width=66, anchor="center")
        group_tree.column("rate", width=72, anchor="center")
        group_tree.column("gross", width=98, anchor="e")
        group_tree.column("fee", width=98, anchor="e")
        group_tree.column("funding", width=98, anchor="e")
        group_tree.column("net", width=98, anchor="e")
        group_tree.column("closed", width=150, anchor="center")
        group_tree.grid(row=0, column=0, sticky="nsew")
        group_tree.bind("<Double-1>", self._on_strategy_book_group_tree_double_click)
        group_tree.bind("<Motion>", self._on_strategy_book_tree_hover)
        group_tree.bind("<Leave>", self._on_strategy_book_tree_hover_leave)
        group_scroll = ttk.Scrollbar(summary_frame, orient="vertical", command=group_tree.yview)
        group_scroll.grid(row=0, column=1, sticky="ns")
        group_tree.configure(yscrollcommand=group_scroll.set)

        ledger_frame = ttk.LabelFrame(container, text="账本流水", padding=12)
        ledger_frame.grid(row=3, column=0, sticky="nsew", pady=(10, 0))
        ledger_frame.columnconfigure(0, weight=1)
        ledger_frame.rowconfigure(0, weight=1)
        self._strategy_book_ledger_tree = ttk.Treeview(
            ledger_frame,
            columns=(
                "closed",
                "api",
                "trader",
                "strategy",
                "symbol",
                "bar",
                "direction",
                "status",
                "session",
                "opened",
                "entry",
                "exit",
                "size",
                "gross",
                "fee",
                "funding",
                "net",
                "reason",
            ),
            show="headings",
            selectmode="browse",
        )
        ledger_tree = self._strategy_book_ledger_tree
        ledger_tree.heading("closed", text="平仓时间")
        ledger_tree.heading("api", text="API")
        ledger_tree.heading("trader", text="交易员(双击打开)")
        ledger_tree.heading("strategy", text="策略")
        ledger_tree.heading("symbol", text="标的(双击K线)")
        ledger_tree.heading("bar", text="周期")
        ledger_tree.heading("direction", text="方向")
        ledger_tree.heading("status", text="状态")
        ledger_tree.heading("session", text="会话(双击日志)")
        ledger_tree.heading("opened", text="开仓时间")
        ledger_tree.heading("entry", text="开仓价")
        ledger_tree.heading("exit", text="平仓价")
        ledger_tree.heading("size", text="数量")
        ledger_tree.heading("gross", text="毛盈亏")
        ledger_tree.heading("fee", text="手续费")
        ledger_tree.heading("funding", text="资金费")
        ledger_tree.heading("net", text="净盈亏")
        ledger_tree.heading("reason", text="原因")
        ledger_tree.column("closed", width=150, anchor="center")
        ledger_tree.column("api", width=84, anchor="center")
        ledger_tree.column("trader", width=92, anchor="center")
        ledger_tree.column("strategy", width=150, anchor="w")
        ledger_tree.column("symbol", width=170, anchor="w")
        ledger_tree.column("bar", width=68, anchor="center")
        ledger_tree.column("direction", width=82, anchor="center")
        ledger_tree.column("status", width=92, anchor="center")
        ledger_tree.column("session", width=72, anchor="center")
        ledger_tree.column("opened", width=150, anchor="center")
        ledger_tree.column("entry", width=90, anchor="e")
        ledger_tree.column("exit", width=90, anchor="e")
        ledger_tree.column("size", width=82, anchor="e")
        ledger_tree.column("gross", width=98, anchor="e")
        ledger_tree.column("fee", width=98, anchor="e")
        ledger_tree.column("funding", width=98, anchor="e")
        ledger_tree.column("net", width=98, anchor="e")
        ledger_tree.column("reason", width=220, anchor="w")
        ledger_tree.grid(row=0, column=0, sticky="nsew")
        ledger_tree.bind("<<TreeviewSelect>>", self._on_strategy_book_ledger_selected)
        ledger_tree.bind("<Double-1>", self._on_strategy_book_ledger_tree_double_click)
        ledger_tree.bind("<Motion>", self._on_strategy_book_tree_hover)
        ledger_tree.bind("<Leave>", self._on_strategy_book_tree_hover_leave)
        ledger_v_scroll = ttk.Scrollbar(ledger_frame, orient="vertical", command=ledger_tree.yview)
        ledger_v_scroll.grid(row=0, column=1, sticky="ns")
        ledger_x_scroll = ttk.Scrollbar(ledger_frame, orient="horizontal", command=ledger_tree.xview)
        ledger_x_scroll.grid(row=1, column=0, sticky="ew", pady=(6, 0))
        ledger_tree.configure(yscrollcommand=ledger_v_scroll.set, xscrollcommand=ledger_x_scroll.set)

        self._refresh_strategy_book_window()

    def _daily_trade_report_trades(self) -> list[DailyTrade]:
        # Keep the dependency local as well as at module scope so a hot-upgraded
        # server cannot retain a stale module namespace from the previous build.
        from okx_quant.daily_trade_report import (
            daily_trade_from_position_history as _daily_trade_from_position_history,
            daily_trade_from_strategy_ledger as _daily_trade_from_strategy_ledger,
        )

        ledger_trades = [_daily_trade_from_strategy_ledger(record) for record in self._strategy_trade_ledger_records]
        trades = list(ledger_trades)

        # The server may have fresh exchange history even when a strategy row
        # has not yet been reconciled into the strategy ledger. Include the
        # per-API cache so the report reflects actual fills immediately.
        history_root = Path(data_root()) / "state" / "history"
        ledger_signatures = {
            (trade.api_name.casefold(), trade.symbol, trade.closed_at, trade.net_pnl)
            for trade in ledger_trades
        }
        if history_root.exists():
            for profile_dir in history_root.iterdir():
                if not profile_dir.is_dir():
                    continue
                for environment_dir in profile_dir.iterdir():
                    if not environment_dir.is_dir():
                        continue
                    try:
                        cached_records = load_history_cache_records(
                            "positions", profile_dir.name, environment_dir.name
                        )
                        cached_records = _collapse_position_history_records(cached_records)
                    except Exception:
                        continue
                    for cached_record in cached_records:
                        item = _position_history_item_from_cache(cached_record)
                        if item is None:
                            continue
                        trade = _daily_trade_from_position_history(
                            item,
                            api_name=profile_dir.name,
                            environment=environment_dir.name,
                        )
                        signature = (trade.api_name.casefold(), trade.symbol, trade.closed_at, trade.net_pnl)
                        if signature in ledger_signatures:
                            continue
                        ledger_signatures.add(signature)
                        trades.append(trade)

        for session in self.sessions.values():
            active = getattr(session, "active_trade", None)
            opened_at = getattr(active, "opened_logged_at", None) if active is not None else None
            if active is None or opened_at is None:
                continue
            trades.append(
                DailyTrade(
                    trade_key=f"open:{session.session_id}:{getattr(active, 'round_id', '')}",
                    api_name=session.api_name,
                    environment="live",
                    symbol=session.symbol,
                    strategy_name=session.strategy_name,
                    session_id=session.session_id,
                    direction=session.direction_label,
                    opened_at=opened_at,
                    closed_at=None,
                    entry_price=getattr(active, "entry_price", None),
                    exit_price=None,
                    size=getattr(active, "size", None),
                    gross_pnl=None,
                    fee=Decimal("0"),
                    funding_fee=Decimal("0"),
                    net_pnl=None,
                    close_reason="-",
                    status="持仓中",
                    source="运行中策略",
                )
            )
        return trades

    def open_daily_trade_report_window(self) -> None:
        existing = getattr(self, "_daily_trade_report_window", None)
        if existing is not None and _widget_exists(existing):
            existing.focus_force()
            self._refresh_daily_trade_report_window()
            return

        window = Toplevel(self.root)
        apply_window_icon(window)
        window.title("API每日交易报表")
        apply_adaptive_window_geometry(window, width_ratio=0.86, height_ratio=0.78, min_width=1180, min_height=680)
        self._daily_trade_report_window = window
        window.protocol("WM_DELETE_WINDOW", lambda: (window.destroy(), setattr(self, "_daily_trade_report_window", None)))

        container = ttk.Frame(window, padding=12)
        container.pack(fill="both", expand=True)
        container.columnconfigure(0, weight=1)
        container.rowconfigure(2, weight=1)
        header = ttk.Frame(container)
        header.grid(row=0, column=0, sticky="ew", pady=(0, 8))
        header.columnconfigure(7, weight=1)
        ttk.Label(header, text="API").grid(row=0, column=0, sticky="w")
        self._daily_trade_report_api_var = StringVar(value="全部API")
        api_values = ["全部API"] + sorted(
            {record.api_name for record in self._strategy_trade_ledger_records if record.api_name}
            | {session.api_name for session in self.sessions.values() if session.api_name},
            key=str.casefold,
        )
        self._daily_trade_report_api_combo = ttk.Combobox(header, textvariable=self._daily_trade_report_api_var, values=api_values, state="readonly", width=14)
        self._daily_trade_report_api_combo.grid(row=0, column=1, padx=(6, 14))
        ttk.Label(header, text="开始日期").grid(row=0, column=2, sticky="w")
        self._daily_trade_report_start_var = StringVar(value=(date.today() - timedelta(days=6)).isoformat())
        ttk.Entry(header, textvariable=self._daily_trade_report_start_var, width=12).grid(row=0, column=3, padx=(6, 14))
        ttk.Label(header, text="结束日期").grid(row=0, column=4, sticky="w")
        self._daily_trade_report_end_var = StringVar(value=date.today().isoformat())
        ttk.Entry(header, textvariable=self._daily_trade_report_end_var, width=12).grid(row=0, column=5, padx=(6, 14))
        ttk.Button(header, text="刷新", command=self._refresh_daily_trade_report_window).grid(row=0, column=6, padx=(0, 6))
        ttk.Button(header, text="导出 CSV", command=lambda: self._export_daily_trade_report("csv")).grid(row=0, column=7, sticky="w", padx=(0, 6))
        ttk.Button(header, text="导出 HTML", command=lambda: self._export_daily_trade_report("html")).grid(row=0, column=8, sticky="w")

        self._daily_trade_report_status_var = StringVar(value="按平仓日统计；未平仓单计入开仓日的未平仓数量。")
        ttk.Label(container, textvariable=self._daily_trade_report_status_var, justify="left").grid(row=1, column=0, sticky="w", pady=(0, 8))
        notebook = ttk.Notebook(container)
        notebook.grid(row=2, column=0, sticky="nsew")
        self._daily_trade_report_trees = {}
        for key, title, columns in (
            ("daily", "每日汇总", ("日期", "API", "开仓", "平仓", "盈利", "亏损", "毛盈亏", "手续费", "资金费", "净盈亏", "未平仓")),
            ("symbol", "品种汇总", ("日期", "API", "品种", "平仓", "盈利", "亏损", "净盈亏")),
            ("strategy", "策略汇总", ("日期", "API", "策略", "平仓", "盈利", "亏损", "净盈亏")),
            ("detail", "交易明细", ("平仓时间", "API", "品种", "策略", "会话", "方向", "开仓时间", "开仓价", "平仓价", "数量", "净盈亏", "状态", "来源", "原因")),
        ):
            frame = ttk.Frame(notebook)
            frame.rowconfigure(0, weight=1)
            frame.columnconfigure(0, weight=1)
            tree = ttk.Treeview(frame, columns=columns, show="headings", selectmode="browse")
            for column in columns:
                tree.heading(column, text=column)
                width = 170 if column == "净盈亏" else 105
                tree.column(column, width=width, anchor="e" if column in {"开仓", "平仓", "盈利", "亏损", "毛盈亏", "手续费", "资金费", "净盈亏", "未平仓", "数量", "开仓价", "平仓价"} else "w")
            tree.grid(row=0, column=0, sticky="nsew")
            scrollbar = ttk.Scrollbar(frame, orient="vertical", command=tree.yview)
            scrollbar.grid(row=0, column=1, sticky="ns")
            tree.configure(yscrollcommand=scrollbar.set)
            notebook.add(frame, text=title)
            self._daily_trade_report_trees[key] = tree
        self._refresh_daily_trade_report_window()

    def _refresh_daily_trade_report_window(self) -> None:
        window = getattr(self, "_daily_trade_report_window", None)
        if window is None or not _widget_exists(window):
            return
        try:
            start_date = date.fromisoformat(self._daily_trade_report_start_var.get().strip())
            end_date = date.fromisoformat(self._daily_trade_report_end_var.get().strip())
        except ValueError:
            messagebox.showerror("日期格式错误", "日期请使用 YYYY-MM-DD 格式。", parent=window)
            return
        if start_date > end_date:
            start_date, end_date = end_date, start_date
        try:
            report = build_daily_trade_report(
                self._daily_trade_report_trades(),
                start_date=start_date,
                end_date=end_date,
                api_name=self._daily_trade_report_api_var.get() or "全部API",
            )
        except Exception as exc:
            # Keep a malformed legacy record from escaping the Tk callback and
            # taking down the report window (or obscuring the running strategies).
            self._daily_trade_report_status_var.set(f"刷新失败：{exc}")
            messagebox.showerror("日报刷新失败", str(exc), parent=window)
            return
        self._daily_trade_report = report
        trees = self._daily_trade_report_trees
        daily_tree = trees["daily"]
        daily_tree.delete(*daily_tree.get_children())
        for row in report.daily:
            daily_tree.insert("", "end", values=(row.report_date.isoformat(), row.api_name, row.opened_count, row.closed_count, row.win_count, row.loss_count, format_report_decimal(row.gross_pnl, signed=True), format_report_decimal(row.fee, signed=True), format_report_decimal(row.funding_fee, signed=True), format_report_pnl_with_r(row.net_pnl, row.risk_amount), row.open_count))
        for key, rows in (("symbol", report.by_symbol), ("strategy", report.by_strategy)):
            tree = trees[key]
            tree.delete(*tree.get_children())
            for row in rows:
                tree.insert("", "end", values=(row.report_date.isoformat(), row.api_name, row.group_name, row.closed_count, row.win_count, row.loss_count, format_report_pnl_with_r(row.net_pnl, row.risk_amount)))
        detail_tree = trees["detail"]
        detail_tree.delete(*detail_tree.get_children())
        for trade in report.trades:
            detail_tree.insert("", "end", values=((trade.closed_at or trade.opened_at).strftime("%Y-%m-%d %H:%M") if (trade.closed_at or trade.opened_at) else "-", trade.api_name, trade.symbol, trade.strategy_name, trade.session_id, trade.direction, trade.opened_at.strftime("%Y-%m-%d %H:%M") if trade.opened_at else "-", trade.entry_price or "-", trade.exit_price or "-", trade.size or "-", format_report_pnl_with_r(trade.net_pnl, trade.risk_amount), trade.status, trade.source, trade.close_reason))
        net = sum((row.net_pnl for row in report.daily), Decimal("0"))
        risk = sum((row.risk_amount for row in report.daily), Decimal("0"))
        self._daily_trade_report_status_var.set(f"{report.start_date} 至 {report.end_date} | 记录 {len(report.trades)} 条 | 已结算净盈亏 {format_report_pnl_with_r(net, risk)}")

    def _export_daily_trade_report(self, kind: str) -> None:
        report = getattr(self, "_daily_trade_report", None)
        window = getattr(self, "_daily_trade_report_window", None)
        if report is None or window is None:
            messagebox.showinfo("暂无数据", "请先刷新日报。", parent=window)
            return
        suffix = ".csv" if kind == "csv" else ".html"
        path = filedialog.asksaveasfilename(parent=window, title="导出 API 每日交易报表", defaultextension=suffix, filetypes=[("CSV", "*.csv"), ("HTML", "*.html")])
        if not path:
            return
        Path(path).write_text(report_to_csv(report) if kind == "csv" else report_to_html(report), encoding="utf-8-sig" if kind == "csv" else "utf-8")
        self._daily_trade_report_status_var.set(f"已导出：{path}")

    def _close_strategy_book_window(self) -> None:
        if self._strategy_book_window is not None and _widget_exists(self._strategy_book_window):
            self._strategy_book_window.destroy()
        self._strategy_book_window = None
        self._strategy_book_group_tree = None
        self._strategy_book_ledger_tree = None
        self._strategy_book_api_combo = None
        self._strategy_book_trader_combo = None
        self._strategy_book_strategy_combo = None
        self._strategy_book_symbol_combo = None
        self._strategy_book_bar_combo = None
        self._strategy_book_direction_combo = None
        self._strategy_book_status_combo = None

    def _current_strategy_book_filters(self) -> NormalStrategyBookFilters:
        return NormalStrategyBookFilters(
            api_name=_strategy_book_filter_normalized(
                self.strategy_book_api_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_API,
            ),
            trader_label=_strategy_book_filter_normalized(
                self.strategy_book_trader_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_TRADER,
            ),
            strategy_name=_strategy_book_filter_normalized(
                self.strategy_book_strategy_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_STRATEGY,
            ),
            symbol=_strategy_book_filter_normalized(
                self.strategy_book_symbol_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_SYMBOL,
            ),
            bar=_strategy_book_filter_normalized(
                self.strategy_book_bar_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_BAR,
            ),
            direction_label=_strategy_book_filter_normalized(
                self.strategy_book_direction_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_DIRECTION,
            ),
            status=_strategy_book_filter_normalized(
                self.strategy_book_status_filter.get(),
                STRATEGY_BOOK_FILTER_ALL_STATUS,
            ),
        )

    def _reset_strategy_book_filters(self) -> None:
        self.strategy_book_api_filter.set(STRATEGY_BOOK_FILTER_ALL_API)
        self.strategy_book_trader_filter.set(STRATEGY_BOOK_FILTER_ALL_TRADER)
        self.strategy_book_strategy_filter.set(STRATEGY_BOOK_FILTER_ALL_STRATEGY)
        self.strategy_book_symbol_filter.set(STRATEGY_BOOK_FILTER_ALL_SYMBOL)
        self.strategy_book_bar_filter.set(STRATEGY_BOOK_FILTER_ALL_BAR)
        self.strategy_book_direction_filter.set(STRATEGY_BOOK_FILTER_ALL_DIRECTION)
        self.strategy_book_status_filter.set(STRATEGY_BOOK_FILTER_ALL_STATUS)
        self._refresh_strategy_book_window()

    def _on_strategy_book_filter_changed(self, *_: object) -> None:
        self._refresh_strategy_book_window()

    def _refresh_strategy_book_filter_controls(self) -> None:
        options = _build_normal_strategy_book_filter_options(
            self._strategy_trade_ledger_records,
            self._strategy_history_records,
        )
        control_specs = (
            (
                self._strategy_book_api_combo,
                self.strategy_book_api_filter,
                options["api_name"],
                STRATEGY_BOOK_FILTER_ALL_API,
            ),
            (
                self._strategy_book_trader_combo,
                self.strategy_book_trader_filter,
                options["trader_label"],
                STRATEGY_BOOK_FILTER_ALL_TRADER,
            ),
            (
                self._strategy_book_strategy_combo,
                self.strategy_book_strategy_filter,
                options["strategy_name"],
                STRATEGY_BOOK_FILTER_ALL_STRATEGY,
            ),
            (
                self._strategy_book_symbol_combo,
                self.strategy_book_symbol_filter,
                options["symbol"],
                STRATEGY_BOOK_FILTER_ALL_SYMBOL,
            ),
            (
                self._strategy_book_bar_combo,
                self.strategy_book_bar_filter,
                options["bar"],
                STRATEGY_BOOK_FILTER_ALL_BAR,
            ),
            (
                self._strategy_book_direction_combo,
                self.strategy_book_direction_filter,
                options["direction_label"],
                STRATEGY_BOOK_FILTER_ALL_DIRECTION,
            ),
            (
                self._strategy_book_status_combo,
                self.strategy_book_status_filter,
                options["status"],
                STRATEGY_BOOK_FILTER_ALL_STATUS,
            ),
        )
        for combo, variable, values, default_value in control_specs:
            if combo is None or not _widget_exists(combo):
                continue
            combo.configure(values=values)
            current_value = variable.get()
            variable.set(current_value if current_value in values else default_value)

    def _refresh_strategy_book_window(self) -> None:
        if self._strategy_book_window is None or not _widget_exists(self._strategy_book_window):
            return
        self._refresh_strategy_book_filter_controls()
        filters = self._current_strategy_book_filters()
        summary = _build_normal_strategy_book_summary(
            self._strategy_trade_ledger_records,
            self._strategy_history_records,
            filters=filters,
        )
        self.strategy_book_summary_text.set(_normal_strategy_book_summary_text(summary))
        self._refresh_strategy_book_group_tree(filters=filters)
        self._refresh_strategy_book_ledger_tree(filters=filters)

    def _refresh_strategy_book_group_tree(self, *, filters: NormalStrategyBookFilters | None = None) -> None:
        tree = self._strategy_book_group_tree
        if tree is None or not _widget_exists(tree):
            return
        try:
            selected = tree.selection()
        except TclError:
            selected = ()
        selected_id = selected[0] if selected else None
        for item_id in tree.get_children():
            tree.delete(item_id)
        for row_id, values in _build_normal_strategy_book_group_rows(
            self._strategy_trade_ledger_records,
            self._strategy_history_records,
            filters=filters,
        ):
            tree.insert("", END, iid=row_id, values=values)
        if selected_id is not None and tree.exists(selected_id):
            tree.selection_set(selected_id)
            tree.focus(selected_id)
            tree.see(selected_id)

    def _refresh_strategy_book_ledger_tree(self, *, filters: NormalStrategyBookFilters | None = None) -> None:
        tree = self._strategy_book_ledger_tree
        if tree is None or not _widget_exists(tree):
            return
        try:
            selected = tree.selection()
        except TclError:
            selected = ()
        selected_id = selected[0] if selected else None
        for item_id in tree.get_children():
            tree.delete(item_id)
        for row_id, values in _build_normal_strategy_book_ledger_rows(
            self._strategy_trade_ledger_records,
            self._strategy_history_records,
            filters=filters,
        ):
            session_id = str(values[8] or "").strip()
            tree.insert("", END, iid=row_id, values=values, tags=(session_id,))
        if selected_id is not None and tree.exists(selected_id):
            tree.selection_set(selected_id)
            tree.focus(selected_id)
            tree.see(selected_id)

    def _on_strategy_book_ledger_selected(self, *_: object) -> None:
        tree = self._strategy_book_ledger_tree
        if tree is None or not _widget_exists(tree):
            return
        try:
            selection = tree.selection()
        except TclError:
            selection = ()
        if not selection:
            return
        tags = tree.item(selection[0], "tags")
        session_id = tags[0] if tags else ""
        if session_id:
            self._focus_session_row(session_id)

    @staticmethod
    def _strategy_book_tree_double_click_hint(column_id: str) -> str:
        return {
            "#2": "双击打开并定位对应交易员",
            "#4": "双击打开对应会话的实时K线图（若仍存在）",
            "#9": "双击打开对应会话的独立日志（若仍存在）",
        }.get(str(column_id or "").strip(), "")

    def _show_strategy_book_tree_hover_tip(self, text: str, *, x_root: int, y_root: int) -> None:
        if not text:
            self._hide_strategy_book_tree_hover_tip()
            return
        if self._strategy_book_tree_hover_tip_window is None or not self._strategy_book_tree_hover_tip_window.winfo_exists():
            window = Toplevel(self.root)
            window.withdraw()
            window.overrideredirect(True)
            window.attributes("-topmost", True)
            label = ttk.Label(window, text=text, padding=(8, 4), relief="solid", borderwidth=1)
            label.pack()
            self._strategy_book_tree_hover_tip_window = window
            self._strategy_book_tree_hover_tip_label = label
        else:
            window = self._strategy_book_tree_hover_tip_window
            label = self._strategy_book_tree_hover_tip_label
            if label is not None:
                label.configure(text=text)
        if window is None:
            return
        window.geometry(f"+{x_root + 12}+{y_root + 16}")
        window.deiconify()

    def _hide_strategy_book_tree_hover_tip(self) -> None:
        window = self._strategy_book_tree_hover_tip_window
        if window is not None and window.winfo_exists():
            window.withdraw()
        self._strategy_book_tree_hover_tip_column = ""

    def _on_strategy_book_tree_hover(self, event: object) -> None:
        tree = getattr(event, "widget", None)
        if tree is None:
            self._hide_strategy_book_tree_hover_tip()
            return
        try:
            x = int(getattr(event, "x", 0) or 0)
            y = int(getattr(event, "y", 0) or 0)
            x_root = int(getattr(event, "x_root", 0) or 0)
            y_root = int(getattr(event, "y_root", 0) or 0)
            region = str(tree.identify_region(x, y))
            column_id = str(tree.identify_column(x))
        except Exception:
            self._hide_strategy_book_tree_hover_tip()
            return
        if region != "heading":
            self._hide_strategy_book_tree_hover_tip()
            return
        tip_text = QuantApp._strategy_book_tree_double_click_hint(column_id)
        if not tip_text:
            self._hide_strategy_book_tree_hover_tip()
            return
        self._strategy_book_tree_hover_tip_column = column_id
        self._show_strategy_book_tree_hover_tip(tip_text, x_root=x_root, y_root=y_root)

    def _on_strategy_book_tree_hover_leave(self, *_: object) -> None:
        self._hide_strategy_book_tree_hover_tip()

    def _on_strategy_book_group_tree_double_click(self, event: object) -> str | None:
        tree = self._strategy_book_group_tree
        if tree is None or not _widget_exists(tree):
            return None
        try:
            column_id = str(tree.identify_column(getattr(event, "x", 0) or 0))
            row_id = str(tree.identify_row(getattr(event, "y", 0) or 0)).strip()
        except Exception:
            return None
        if not row_id:
            return None
        values = tree.item(row_id, "values")
        if column_id == "#2":
            trader_id = str(values[1] if len(values) > 1 else "").strip()
            if trader_id and trader_id != "-":
                self.open_trader_desk_window_for_trader(trader_id)
                return "break"
        if column_id == "#4":
            strategy_name = str(values[2] if len(values) > 2 else "").strip()
            symbol = str(values[3] if len(values) > 3 else "").strip()
            bar = str(values[4] if len(values) > 4 else "").strip()
            direction = str(values[5] if len(values) > 5 else "").strip()
            for session in self.sessions.values():
                if (
                    (session.strategy_name or "").strip() == strategy_name
                    and (session.symbol or "").strip() == symbol
                    and str(getattr(getattr(session, "config", None), "bar", "") or "").strip() == bar
                    and (session.direction_label or "").strip() == direction
                ):
                    self.open_strategy_live_chart_window(session.session_id)
                    return "break"
        return None

    def _on_strategy_book_ledger_tree_double_click(self, event: object) -> str | None:
        tree = self._strategy_book_ledger_tree
        if tree is None or not _widget_exists(tree):
            return None
        try:
            column_id = str(tree.identify_column(getattr(event, "x", 0) or 0))
            row_id = str(tree.identify_row(getattr(event, "y", 0) or 0)).strip()
        except Exception:
            return None
        if not row_id:
            return None
        values = tree.item(row_id, "values")
        tags = tree.item(row_id, "tags")
        session_id = str(tags[0] if tags else "").strip()
        if column_id == "#3":
            trader_id = str(values[2] if len(values) > 2 else "").strip()
            if trader_id and trader_id != "-":
                self.open_trader_desk_window_for_trader(trader_id)
                return "break"
        if column_id == "#5" and session_id:
            self.open_strategy_live_chart_window(session_id)
            return "break"
        if column_id == "#9" and session_id:
            self.open_strategy_session_log(session_id)
            return "break"
        return None

    @staticmethod
    def _session_blocks_history_deletion(session: StrategySession) -> bool:
        return session.engine.is_running or session.status in {"运行中", "停止中", "待恢复", "恢复中"}

    def _remove_strategy_history_records(self, record_ids: list[str], *, selected_before: str | None = None) -> tuple[int, int]:
        removed_count = 0
        blocked_count = 0
        blocked_ids: set[str] = set()
        removed_ids: set[str] = set()
        for record_id in record_ids:
            record = self._strategy_history_by_id.get(record_id)
            if record is None:
                continue
            session = self._session_by_history_record_id(record_id)
            if session is not None and self._session_blocks_history_deletion(session):
                blocked_count += 1
                blocked_ids.add(record_id)
                continue
            if session is not None:
                session.history_record_id = None
            self._strategy_history_by_id.pop(record_id, None)
            removed_count += 1
            removed_ids.add(record_id)
        if removed_count:
            self._strategy_history_records = [
                record for record in self._strategy_history_records if record.record_id not in set(record_ids) - blocked_ids
            ]
            if removed_ids:
                self._strategy_trade_ledger_records = [
                    record
                    for record in self._strategy_trade_ledger_records
                    if record.history_record_id not in removed_ids
                ]
                self._strategy_trade_ledger_by_id = {
                    record.record_id: record for record in self._strategy_trade_ledger_records
                }
                self._save_strategy_trade_ledger_records()
            self._save_strategy_history_records()
        self._render_strategy_history_view(selected_before=selected_before)
        return removed_count, blocked_count

    def delete_selected_strategy_history_record(self) -> None:
        parent = self._strategy_history_window if _widget_exists(self._strategy_history_window) else self.root
        record = self._selected_strategy_history_record()
        if record is None:
            messagebox.showinfo("提示", "请先在历史策略列表中选中一条记录。", parent=parent)
            return
        session = self._session_by_history_record_id(record.record_id)
        if session is not None and self._session_blocks_history_deletion(session):
            messagebox.showinfo(
                "提示",
                "这条历史记录对应的策略仍在运行或停止中，暂时不能删除。\n请先在运行中策略列表处理完成后再删。",
                parent=parent,
            )
            return
        confirmed = messagebox.askyesno(
            "确认删除",
            "确认删除当前选中的历史策略记录吗？\n\n只删除历史记录，不删除独立日志文件。",
            parent=parent,
        )
        if not confirmed:
            return
        removed_count, _ = self._remove_strategy_history_records([record.record_id], selected_before=record.record_id)
        if removed_count:
            self._enqueue_log(f"[历史策略 {record.record_id}] 已删除选中历史记录；独立日志文件保留。")

    def clear_strategy_history_records(self) -> None:
        parent = self._strategy_history_window if _widget_exists(self._strategy_history_window) else self.root
        if not self._strategy_history_records:
            messagebox.showinfo("提示", "当前没有可清空的历史策略记录。", parent=parent)
            return
        deletable_count = 0
        for record in self._strategy_history_records:
            session = self._session_by_history_record_id(record.record_id)
            if session is None or not self._session_blocks_history_deletion(session):
                deletable_count += 1
        if deletable_count <= 0:
            messagebox.showinfo(
                "提示",
                "当前历史列表里的记录都仍被运行中的策略占用，暂时不能清空。",
                parent=parent,
            )
            return
        confirmed = messagebox.askyesno(
            "确认清空",
            f"确认清空 {deletable_count} 条历史策略记录吗？\n\n运行中的策略记录会保留，独立日志文件不会删除。",
            parent=parent,
        )
        if not confirmed:
            return
        selected_before = self._strategy_history_selected_record_id
        record_ids = [record.record_id for record in self._strategy_history_records]
        removed_count, blocked_count = self._remove_strategy_history_records(record_ids, selected_before=selected_before)
        if removed_count:
            message = f"已清空 {removed_count} 条历史策略记录；独立日志文件保留。"
            if blocked_count:
                message += f" 另有 {blocked_count} 条运行中的记录已保留。"
            self._enqueue_log(message)

    def _selected_strategy_history_log_path(self) -> Path | None:
        record = self._selected_strategy_history_record()
        if record is None:
            return None
        return _coerce_log_file_path(record.log_file_path)

    def copy_selected_strategy_history_log_path(self) -> None:
        parent = self._strategy_history_window if _widget_exists(self._strategy_history_window) else self.root
        record = self._selected_strategy_history_record()
        if record is None:
            messagebox.showinfo("提示", "请先在历史策略列表中选中一条记录。", parent=parent)
            return
        log_path = self._selected_strategy_history_log_path()
        if log_path is None:
            messagebox.showinfo("提示", "这条历史策略还没有记录独立日志路径。", parent=parent)
            return
        self.root.clipboard_clear()
        self.root.clipboard_append(str(log_path))
        self._enqueue_log(f"[历史策略 {record.record_id}] 已复制独立日志路径：{log_path}")

    def open_selected_strategy_history_log(self) -> None:
        parent = self._strategy_history_window if _widget_exists(self._strategy_history_window) else self.root
        record = self._selected_strategy_history_record()
        if record is None:
            messagebox.showinfo("提示", "请先在历史策略列表中选中一条记录。", parent=parent)
            return
        log_path = self._selected_strategy_history_log_path()
        if log_path is None:
            messagebox.showinfo("提示", "这条历史策略还没有记录独立日志路径。", parent=parent)
            return
        if not log_path.exists():
            messagebox.showerror("打开失败", f"日志文件不存在：\n{log_path}", parent=parent)
            return
        startfile = getattr(os, "startfile", None)
        if not callable(startfile):
            messagebox.showerror("打开失败", "当前系统不支持直接打开日志文件。", parent=parent)
            return
        startfile(str(log_path))
        self._enqueue_log(f"[历史策略 {record.record_id}] 已打开独立日志：{log_path}")

    def _on_strategy_history_selected(self, *_: object) -> None:
        record = self._selected_strategy_history_record()
        self._strategy_history_selected_record_id = record.record_id if record is not None else None
        self._refresh_selected_strategy_history_details()

    @staticmethod
    def _strategy_history_tree_double_click_hint(column_id: str) -> str:
        return {
            "#1": "双击打开这条历史策略的独立日志",
            "#4": "双击打开对应会话的实时K线图（若仍存在）",
        }.get(str(column_id or "").strip(), "")

    def _show_strategy_history_tree_hover_tip(self, text: str, *, x_root: int, y_root: int) -> None:
        if not text:
            self._hide_strategy_history_tree_hover_tip()
            return
        if self._history_tree_hover_tip_window is None or not self._history_tree_hover_tip_window.winfo_exists():
            window = Toplevel(self.root)
            window.withdraw()
            window.overrideredirect(True)
            window.attributes("-topmost", True)
            label = ttk.Label(window, text=text, padding=(8, 4), relief="solid", borderwidth=1)
            label.pack()
            self._history_tree_hover_tip_window = window
            self._history_tree_hover_tip_label = label
        else:
            window = self._history_tree_hover_tip_window
            label = self._history_tree_hover_tip_label
            if label is not None:
                label.configure(text=text)
        if window is None:
            return
        window.geometry(f"+{x_root + 12}+{y_root + 16}")
        window.deiconify()

    def _hide_strategy_history_tree_hover_tip(self) -> None:
        window = self._history_tree_hover_tip_window
        if window is not None and window.winfo_exists():
            window.withdraw()
        self._history_tree_hover_tip_column = ""

    def _on_strategy_history_tree_hover(self, event: object) -> None:
        tree = self._strategy_history_tree
        if tree is None or not _widget_exists(tree):
            self._hide_strategy_history_tree_hover_tip()
            return
        try:
            x = int(getattr(event, "x", 0) or 0)
            y = int(getattr(event, "y", 0) or 0)
            x_root = int(getattr(event, "x_root", 0) or 0)
            y_root = int(getattr(event, "y_root", 0) or 0)
            region = str(tree.identify_region(x, y))
            column_id = str(tree.identify_column(x))
        except Exception:
            self._hide_strategy_history_tree_hover_tip()
            return
        if region != "heading":
            self._hide_strategy_history_tree_hover_tip()
            return
        tip_text = QuantApp._strategy_history_tree_double_click_hint(column_id)
        if not tip_text:
            self._hide_strategy_history_tree_hover_tip()
            return
        self._history_tree_hover_tip_column = column_id
        self._show_strategy_history_tree_hover_tip(tip_text, x_root=x_root, y_root=y_root)

    def _on_strategy_history_tree_hover_leave(self, *_: object) -> None:
        self._hide_strategy_history_tree_hover_tip()

    def _on_strategy_history_tree_double_click(self, event: object) -> str | None:
        tree = self._strategy_history_tree
        if tree is None or not _widget_exists(tree):
            return None
        try:
            column_id = str(tree.identify_column(getattr(event, "x", 0) or 0))
            row_id = str(tree.identify_row(getattr(event, "y", 0) or 0)).strip()
        except Exception:
            return None
        if not row_id:
            return None
        record = self._strategy_history_by_id.get(row_id)
        if record is None:
            return None
        self._strategy_history_selected_record_id = record.record_id
        try:
            tree.selection_set(record.record_id)
        except Exception:
            pass
        if column_id == "#1":
            self.open_selected_strategy_history_log()
            return "break"
        if column_id == "#4":
            session = self._session_by_history_record_id(record.record_id)
            if session is None:
                return None
            self.open_strategy_live_chart_window(session.session_id)
            return "break"
        return None

    def _refresh_selected_strategy_history_details(self) -> None:
        record = self._selected_strategy_history_record()
        if record is None:
            self.strategy_history_text.set(self._default_strategy_history_text())
            self._set_readonly_text(self._strategy_history_detail, self.strategy_history_text.get())
            return
        self.strategy_history_text.set(
            self._build_strategy_detail_text(
                record_id=record.record_id,
                session_id=record.session_id,
                api_name=record.api_name,
                status=record.status,
                strategy_id=record.strategy_id,
                strategy_name=record.strategy_name,
                symbol=record.symbol,
                direction_label=record.direction_label,
                run_mode_label=record.run_mode_label,
                started_at=record.started_at,
                stopped_at=record.stopped_at,
                ended_reason=record.ended_reason,
                updated_at=record.updated_at,
                config_snapshot=record.config_snapshot,
                log_file_path=record.log_file_path,
                trade_count=record.trade_count,
                win_count=record.win_count,
                gross_pnl_total=record.gross_pnl_total,
                fee_total=record.fee_total,
                funding_total=record.funding_total,
                net_pnl_total=record.net_pnl_total,
                last_close_reason=record.last_close_reason,
            )
        )
        self._set_readonly_text(self._strategy_history_detail, self.strategy_history_text.get())

    def _render_strategy_history_view(self, *, selected_before: str | None = None) -> None:
        tree = self._strategy_history_tree
        if tree is None or not _widget_exists(tree):
            return
        self._refresh_strategy_history_filter_controls()
        self._refresh_strategy_history_tree_headings()
        filters = self._current_strategy_history_filters()
        visible_records = [
            record for record in self._strategy_history_records if _strategy_history_record_matches(record, filters)
        ]
        visible_records.sort(
            key=lambda record: (self._strategy_history_sort_key(record, self._strategy_history_sort_column), record.record_id),
            reverse=self._strategy_history_sort_descending,
        )
        if selected_before is None:
            try:
                current_selection = tree.selection()
                selected_before = current_selection[0] if current_selection else self._strategy_history_selected_record_id
            except TclError:
                selected_before = self._strategy_history_selected_record_id
        for item_id in tree.get_children():
            tree.delete(item_id)
        for record in visible_records:
            tree.insert(
                "",
                END,
                iid=record.record_id,
                values=(
                    record.session_id or "-",
                    record.api_name or "-",
                    record.strategy_name,
                    record.symbol,
                    record.direction_label,
                    record.run_mode_label,
                    _format_optional_usdt_precise(record.net_pnl_total, places=2),
                    record.status,
                    _format_history_datetime(record.started_at),
                    _format_history_datetime(record.stopped_at),
                ),
            )
        remaining_ids = tuple(record.record_id for record in visible_records)
        target = self._next_history_selection_after_mutation(selected_before, remaining_ids)
        if target is not None and tree.exists(target):
            tree.selection_set(target)
            tree.focus(target)
            tree.see(target)
            self._strategy_history_selected_record_id = target
        else:
            self._strategy_history_selected_record_id = None
        self._refresh_selected_strategy_history_details()
