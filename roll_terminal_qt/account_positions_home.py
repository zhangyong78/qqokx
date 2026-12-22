from __future__ import annotations

from collections import Counter
import csv
from dataclasses import replace
import json
import re
import subprocess
import sys
import threading
import time
import traceback
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from types import SimpleNamespace
from typing import Callable

from PySide6.QtCore import QSignalBlocker, QThread, QTimer, Qt, Signal, Slot
from PySide6.QtGui import QAction, QColor, QFont, QPalette
from PySide6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QCheckBox,
    QComboBox,
    QDialog,
    QDialogButtonBox,
    QFrame,
    QFileDialog,
    QGridLayout,
    QHBoxLayout,
    QHeaderView,
    QInputDialog,
    QLabel,
    QLineEdit,
    QMessageBox,
    QPushButton,
    QTableWidget,
    QTableWidgetItem,
    QSplitter,
    QStyle,
    QStyledItemDelegate,
    QStyleOptionViewItem,
    QTabWidget,
    QTextEdit,
    QTreeWidget,
    QTreeWidgetItem,
    QVBoxLayout,
    QWidget,
)


class _PositionTreeDelegate(QStyledItemDelegate):
    """Keep normal cell colors and outline the selected row without filling it."""

    def paint(self, painter, option, index):  # type: ignore[no-untyped-def]
        if index.column() == _POSITION_TREE_COLUMN_INDEX.get("market_value"):
            option = QStyleOptionViewItem(option)
            option.displayAlignment = Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter
        selected = bool(option.state & QStyle.StateFlag.State_Selected)
        if selected:
            option = QStyleOptionViewItem(option)
            # The item view's selected palette uses one foreground color for
            # the whole row.  Removing only this paint state lets the model's
            # foreground brush (buy/sell/profit/loss colors) remain visible.
            option.state &= ~QStyle.StateFlag.State_Selected
        super().paint(painter, option, index)
        if not selected:
            return

        # Draw a light outline across the complete selected row.  The line is
        # painted cell by cell because QTreeWidget delegates receive one cell
        # rect at a time.
        painter.save()
        painter.setPen(QColor("#64748b"))
        rect = option.rect
        painter.drawLine(rect.left(), rect.top(), rect.right(), rect.top())
        painter.drawLine(rect.left(), rect.bottom(), rect.right(), rect.bottom())
        if index.column() == 0:
            painter.drawLine(rect.left(), rect.top(), rect.left(), rect.bottom())
        last_column = index.model().columnCount() - 1
        view = self.parent()
        if view is not None and hasattr(view, "isColumnHidden"):
            while last_column > 0 and view.isColumnHidden(last_column):
                last_column -= 1
        if index.column() == last_column:
            painter.drawLine(rect.right(), rect.top(), rect.right(), rect.bottom())
        painter.restore()


class _HoldingTimeTableWidgetItem(QTableWidgetItem):
    """Display holding time text while sorting by its numeric hour value."""

    def __init__(self, text: str, hours: int | None) -> None:
        super().__init__(text)
        self._holding_hours = hours

    def __lt__(self, other: QTableWidgetItem) -> bool:
        if isinstance(other, _HoldingTimeTableWidgetItem):
            left = self._holding_hours
            right = other._holding_hours
            if left is None:
                return right is not None
            if right is None:
                return False
            return left < right
        return super().__lt__(other)


class _PositionHistoryPnlTableWidgetItem(QTableWidgetItem):
    """Display the formatted P&L while sorting by its numeric value."""

    def __init__(self, text: str, sort_value: Decimal | None) -> None:
        super().__init__(text)
        self._pnl_sort_value = sort_value

    def __lt__(self, other: QTableWidgetItem) -> bool:
        if isinstance(other, _PositionHistoryPnlTableWidgetItem):
            left = self._pnl_sort_value
            right = other._pnl_sort_value
            if left is None:
                return right is not None
            if right is None:
                return False
            return left < right
        return super().__lt__(other)


class _CurrentOrderTpSlDialog(QDialog):
    """Edit the trigger prices attached to the selected pending order."""

    def __init__(
        self,
        parent: QWidget | None,
        item: object,
        *,
        preview_context: dict[str, object] | None = None,
    ) -> None:
        super().__init__(parent)
        self.setWindowTitle("修改止盈止损")
        self.setModal(True)
        self.setMinimumWidth(620)
        self.setStyleSheet(
            """
            QFrame#OrderTpSlCard { background: #f8fafc; border: 1px solid #dbe4ee; border-radius: 9px; }
            QLabel#OrderTpSlTitle { color: #0f172a; font-size: 15px; font-weight: 700; }
            QLabel#OrderTpSlSection { color: #334155; font-weight: 700; }
            QLabel#OrderTpSlMetricName { color: #64748b; font-size: 11px; }
            QLabel#OrderTpSlMetricValue { color: #0f172a; font-size: 13px; font-weight: 650; }
            QLabel#OrderTpSlHint { color: #64748b; }
            QLineEdit { min-height: 28px; padding: 2px 8px; }
            """
        )

        layout = QVBoxLayout(self)
        layout.setContentsMargins(20, 18, 20, 18)
        layout.setSpacing(12)
        title = QLabel("修改参数")
        title.setObjectName("OrderTpSlTitle")
        layout.addWidget(title)
        hint = QLabel("预览使用当前缓存；提交前重新核对交易所委托。留空保持原值；预计平仓毛盈亏未扣手续费、资金费和滑点。")
        hint.setObjectName("OrderTpSlHint")
        hint.setWordWrap(True)
        layout.addWidget(hint)

        self._preview_context = dict(preview_context or {})
        self._current_take_profit = self._decimal_value(getattr(item, "take_profit_trigger_price", None))
        self._current_stop_loss = self._decimal_value(getattr(item, "stop_loss_trigger_price", None))
        direction = str(getattr(item, "side", "") or "").strip().lower()
        direction_text = {"buy": "买入", "sell": "卖出"}.get(direction, direction or "-")
        order_price = self._decimal_value(self._preview_context.get("entry_price"))
        if order_price is None:
            order_price = self._decimal_value(getattr(item, "price", None))
        entry_text = self._format_value(order_price)
        latest_text = self._format_value(self._decimal_value(self._preview_context.get("latest_price")))
        liquidation_text = self._format_value(self._decimal_value(self._preview_context.get("liquidation_price")))
        summary = QFrame()
        summary.setObjectName("OrderTpSlCard")
        summary_layout = QGridLayout(summary)
        summary_layout.setContentsMargins(12, 10, 12, 10)
        summary_layout.setHorizontalSpacing(18)
        summary_layout.setVerticalSpacing(4)

        def add_metric(column: int, name: str, value: str, *, color: str = "") -> None:
            name_label = QLabel(name)
            name_label.setObjectName("OrderTpSlMetricName")
            value_label = QLabel(value)
            value_label.setObjectName("OrderTpSlMetricValue")
            if color:
                value_label.setStyleSheet(f"color: {color};")
            summary_layout.addWidget(name_label, 0, column)
            summary_layout.addWidget(value_label, 1, column)

        holding_direction = str(self._preview_context.get("position_direction") or "")
        add_metric(0, "持仓方向", {"long": "做多", "short": "做空"}.get(holding_direction, "未确认"),
                   color="#2563eb" if holding_direction == "long" else "#dc2626")
        add_metric(1, "开仓均价", entry_text)
        add_metric(2, "最新价", latest_text)
        add_metric(3, "预估强平价", liquidation_text, color="#dc2626")
        layout.addWidget(summary)

        take_profit_card = QFrame()
        take_profit_card.setObjectName("OrderTpSlCard")
        take_profit_layout = QGridLayout(take_profit_card)
        take_profit_layout.setContentsMargins(12, 10, 12, 10)
        take_profit_layout.setHorizontalSpacing(10)
        take_profit_layout.setVerticalSpacing(6)
        take_profit_title = QLabel("止盈")
        take_profit_title.setObjectName("OrderTpSlSection")
        take_profit_title.setStyleSheet("color: #15803d;")
        take_profit_layout.addWidget(take_profit_title, 0, 0, 1, 2)
        self._take_profit_edit = QLineEdit(self._value_text(self._current_take_profit))
        self._take_profit_edit.setPlaceholderText("例如 86500")
        take_profit_layout.addWidget(QLabel("触发价"), 1, 0)
        take_profit_layout.addWidget(self._take_profit_edit, 1, 1)
        self._take_profit_preview = QLabel()
        self._take_profit_preview.setWordWrap(True)
        take_profit_layout.addWidget(self._take_profit_preview, 2, 0, 1, 2)
        layout.addWidget(take_profit_card)

        stop_loss_card = QFrame()
        stop_loss_card.setObjectName("OrderTpSlCard")
        stop_loss_layout = QGridLayout(stop_loss_card)
        stop_loss_layout.setContentsMargins(12, 10, 12, 10)
        stop_loss_layout.setHorizontalSpacing(10)
        stop_loss_layout.setVerticalSpacing(6)
        stop_loss_title = QLabel("止损")
        stop_loss_title.setObjectName("OrderTpSlSection")
        stop_loss_title.setStyleSheet("color: #dc2626;")
        stop_loss_layout.addWidget(stop_loss_title, 0, 0, 1, 2)
        self._stop_loss_edit = QLineEdit(self._value_text(self._current_stop_loss))
        self._stop_loss_edit.setPlaceholderText("例如 82800")
        stop_loss_layout.addWidget(QLabel("触发价"), 1, 0)
        stop_loss_layout.addWidget(self._stop_loss_edit, 1, 1)
        self._stop_loss_preview = QLabel()
        self._stop_loss_preview.setWordWrap(True)
        stop_loss_layout.addWidget(self._stop_loss_preview, 2, 0, 1, 2)
        self._break_even_requested = False
        self._break_even_button = QPushButton("设置保本")
        self._break_even_note = QLabel("按真实持仓和双向手续费计算，提交前再次核对。")
        self._break_even_note.setWordWrap(True)
        stop_loss_layout.addWidget(self._break_even_button, 3, 0, 1, 2)
        stop_loss_layout.addWidget(self._break_even_note, 4, 0, 1, 2)
        self._stop_loss_edit.textEdited.connect(lambda _text: setattr(self, "_break_even_requested", False))
        layout.addWidget(stop_loss_card)

        preview_card = QFrame()
        preview_card.setObjectName("OrderTpSlCard")
        preview_layout = QVBoxLayout(preview_card)
        preview_layout.setContentsMargins(12, 10, 12, 10)
        preview_layout.setSpacing(5)
        preview_title = QLabel("修改后预估")
        preview_title.setObjectName("OrderTpSlSection")
        preview_layout.addWidget(preview_title)
        self._preview_label = QLabel()
        self._preview_label.setWordWrap(True)
        self._preview_label.setObjectName("OrderTpSlHint")
        preview_layout.addWidget(self._preview_label)
        layout.addWidget(preview_card)

        quantity_text = str(self._preview_context.get("quantity_text") or "暂无").strip()
        holding_text = str(self._preview_context.get("holding_text") or "暂无").strip()
        quantity_card = QFrame()
        quantity_card.setObjectName("OrderTpSlCard")
        quantity_layout = QGridLayout(quantity_card)
        quantity_layout.setContentsMargins(12, 8, 12, 8)
        quantity_layout.addWidget(QLabel("数量"), 0, 0)
        self._quantity_value = QLabel(quantity_text)
        quantity_layout.addWidget(self._quantity_value, 0, 1)
        quantity_layout.addWidget(QLabel("持仓量"), 0, 2)
        self._holding_value = QLabel(holding_text)
        quantity_layout.addWidget(self._holding_value, 0, 3)
        layout.addWidget(quantity_card)
        self._take_profit_edit.textChanged.connect(self._refresh_preview)
        self._stop_loss_edit.textChanged.connect(self._refresh_preview)
        self._refresh_preview()

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel,
        )
        buttons.button(QDialogButtonBox.StandardButton.Ok).setText("提交修改")
        buttons.button(QDialogButtonBox.StandardButton.Cancel).setText("取消")
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)

    @staticmethod
    def _value_text(value: object) -> str:
        if value is None:
            return ""
        text = str(value).strip()
        return "" if text in {"", "-1", "-"} else text

    @staticmethod
    def _decimal_value(value: object) -> Decimal | None:
        if value is None:
            return None
        try:
            parsed = Decimal(str(value).strip())
        except Exception:
            return None
        return parsed if parsed.is_finite() and parsed > 0 else None

    @staticmethod
    def _format_value(value: Decimal | None) -> str:
        if value is None or not value.is_finite():
            return "未设置"
        absolute = abs(value)
        if absolute >= Decimal("1"):
            quantum = Decimal("0.01")
        elif absolute >= Decimal("0.01"):
            quantum = Decimal("0.0001")
        else:
            quantum = Decimal("0.00000001")
        return format_decimal(value.quantize(quantum, rounding=ROUND_HALF_UP))

    @staticmethod
    def _format_percent(value: Decimal) -> str:
        return format_decimal_fixed(value, 2)

    @staticmethod
    def _format_amount(value: Decimal) -> str:
        return format_decimal_fixed(value, 2)

    @classmethod
    def _preview_value(cls, text: str, current: Decimal | None) -> tuple[Decimal | None, str | None]:
        value = text.strip()
        if not value:
            return current, None
        try:
            parsed = Decimal(value)
        except Exception:
            return None, "请输入有效数字"
        if not parsed.is_finite() or parsed <= 0:
            return None, "价格必须大于 0"
        return parsed, None

    @classmethod
    def _preview_line(cls, label: str, current: Decimal | None, proposed: Decimal | None, error: str | None) -> str:
        current_text = cls._format_value(current)
        if error:
            return f"{label}：当前 {current_text} → 预估 {error}"
        proposed_text = cls._format_value(proposed)
        if current is None or proposed is None:
            return f"{label}：当前 {current_text} → 预估 {proposed_text}"
        delta = proposed - current
        if delta == 0:
            return f"当前 {current_text} → 修改后保持不变"
        percent = (delta / current) * Decimal("100")
        sign = "+" if delta > 0 else ""
        return (
            f"当前 {current_text} → 修改后 {proposed_text}  |  "
            f"变动 {sign}{cls._format_value(abs(delta))}（{sign}{cls._format_percent(abs(percent))}%）"
        )

    def _estimated_pnl_text(self, label: str, target: Decimal | None) -> str:
        if target is None:
            return f"{label}预计收益：暂无"
        entry = self._decimal_value(self._preview_context.get("entry_price"))
        quantity = self._decimal_value(self._preview_context.get("quantity"))
        contract_value = self._decimal_value(self._preview_context.get("contract_value"))
        base_quantity = self._decimal_value(self._preview_context.get("base_quantity"))
        contract_value_currency = str(self._preview_context.get("contract_value_currency") or "").strip().upper()
        base_currency = str(self._preview_context.get("base_currency") or "").strip().upper()
        instrument_type = str(self._preview_context.get("instrument_type") or "").strip().upper()
        direction = str(self._preview_context.get("position_direction") or "").strip().lower()
        currency = str(self._preview_context.get("pnl_currency") or "USDT").strip().upper()
        if entry is None or entry <= 0:
            return f"{label}预计收益：暂无（缺少开仓均价）"
        if direction not in {"long", "short"}:
            return f"{label}预计收益：暂无（无法确定持仓方向）"
        change = target - entry
        if direction == "short":
            change = -change
        if (
            contract_value is not None
            and quantity is not None
            and (instrument_type == "SPOT" or not contract_value_currency or contract_value_currency == base_currency)
        ):
            estimated = quantity * contract_value * change
        elif base_quantity is not None and instrument_type == "SPOT":
            estimated = base_quantity * change
        else:
            return f"{label}预计收益：暂无（合约结算口径暂不支持估算）"
        sign = "+" if estimated >= 0 else ""
        return f"预计收益：{sign}{self._format_amount(estimated)} {currency}"

    def _relative_latest_text(self, target: Decimal | None) -> str:
        latest = self._decimal_value(self._preview_context.get("latest_price"))
        if target is None or latest is None or latest <= 0:
            return "相对最新价：暂无"
        percent = ((target - latest) / latest) * Decimal("100")
        sign = "+" if percent > 0 else ""
        return f"相对最新价：{sign}{self._format_percent(percent)}%"

    def _refresh_preview(self) -> None:
        tp, tp_error = self._preview_value(self._take_profit_edit.text(), self._current_take_profit)
        sl, sl_error = self._preview_value(self._stop_loss_edit.text(), self._current_stop_loss)
        self._take_profit_preview.setText(
            "\n".join(
                (
                    self._preview_line("止盈", self._current_take_profit, tp, tp_error),
                    self._relative_latest_text(tp),
                    self._estimated_pnl_text("止盈", tp),
                )
            )
        )
        self._take_profit_preview.setStyleSheet("color: #15803d;")
        self._stop_loss_preview.setText(
            "\n".join(
                (
                    self._preview_line("止损", self._current_stop_loss, sl, sl_error),
                    self._relative_latest_text(sl),
                    self._estimated_pnl_text("止损", sl),
                )
            )
        )
        self._stop_loss_preview.setStyleSheet("color: #b91c1c;")
        lines: list[str] = []
        if tp is not None and sl is not None:
            lines.append(f"预估止盈止损价差：{self._format_value(tp - sl)}")
        else:
            lines.append("填入止盈和止损后，将显示预估止盈止损价差。")
        self._preview_label.setText("\n".join(lines))

    def values(self) -> tuple[str, str]:
        return self._take_profit_edit.text().strip(), self._stop_loss_edit.text().strip()

from roll_terminal_qt.app_icon import apply_qt_window_icon
from roll_terminal_qt.option_roll_window import OptionRollQtDialog
from okx_quant.log_utils import append_log_line
from okx_quant.app_paths import data_root
from okx_quant.candle_cache import load_candle_cache, merge_candles, save_candle_cache
from okx_quant.models import Candle, Credentials, EmailNotificationConfig, Instrument, OptionTickBand, StrategyConfig
from okx_quant.notifications import EmailNotifier
from okx_quant.option_roll import is_short_option_position
from okx_quant.okx_client import (
    OkxFillHistoryItem,
    OkxOrderResult,
    OkxPosition,
    OkxPositionHistoryItem,
    OkxRestClient,
    OkxTradeOrderItem,
)
from okx_quant.persistence import (
    load_account_positions_home_view_prefs,
    load_notification_snapshot,
    option_protection_tasks_file_path,
    load_position_notes_snapshot,
    save_account_positions_home_view_prefs,
    save_position_notes_snapshot,
    verify_profile_switch_password,
)
from okx_quant.position_protection import (
    OptionProtectionConfig,
    PositionProtectionManager,
    ProtectionSessionSnapshot,
    derive_position_direction,
    describe_protection_price_logic,
    infer_default_spot_inst_id,
    infer_protection_profit_on_rise,
    normalize_spot_inst_id,
)
from okx_quant.pricing import format_decimal, format_decimal_fixed, snap_to_increment
from okx_quant.ui_shell import (
    _aggregate_position_metrics,
    _asset_group_row_id,
    _build_current_position_note_record,
    _build_group_detail_text,
    _build_group_row_values,
    _build_position_detail_text,
    _bucket_group_row_id,
    _filter_positions,
    _format_margin_mode,
    _format_optional_approx_usdt,
    _format_optional_decimal,
    _format_optional_decimal_fixed,
    _format_optional_integer,
    _format_optional_usdt,
    _format_optional_usdt_precise,
    _format_position_avg_price,
    _format_position_avg_price_usdt,
    _format_position_open_value_approx_usdt,
    _format_position_option_open_premium,
    _format_position_market_value,
    _format_position_note_summary,
    _format_position_option_component_usdt,
    _format_position_option_price_component,
    _format_position_quote_price,
    _format_position_quote_price_usdt,
    _format_position_size,
    _format_position_contracts,
    _format_instrument_type,
    _format_order_source,
    _format_position_unrealized_pnl,
    _infer_upl_currency,
    _format_ratio,
    _format_mark_price,
    _format_position_mark_price_usdt,
    _format_option_trade_side_display,
    _format_network_error_message,
    _format_okx_ms_timestamp,
    _group_positions_for_tree,
    _format_history_side,
    _normalize_position_note_text,
    _option_search_shortcuts,
    _format_trade_order_price,
    _format_trade_order_type,
    _format_trade_order_size,
    _format_trade_order_coin_size_with_fallback,
    _format_trade_order_coin_filled_size_with_fallback,
    _format_trade_order_state,
    _format_trade_order_fee_cell,
    _format_trade_order_tp_sl,
    _trade_order_cancel_reference,
    _trade_order_program_owner_label,
    _build_trade_order_detail_text,
    _build_fill_history_detail_text,
    _build_history_position_note_record,
    _format_fill_history_exec_type,
    _format_fill_history_fee_cell,
    _format_fill_history_pnl,
    _format_fill_history_price,
    _format_fill_history_size_with_fallback,
    _format_position_history_fee_cell,
    _format_position_history_pnl,
    _format_position_history_filter_stats,
    _format_position_history_price,
    _format_position_history_size_with_fallback,
    _format_position_history_trade_side,
    _infer_position_history_pnl_currency,
    _position_history_realized_pnl_usdt,
    _build_position_history_detail_text,
    _position_history_note_key,
    _position_history_note_summary_text,
    _position_delta_value,
    _position_note_current_key,
    _position_contract_value_snapshot,
    _position_realized_pnl_usdt,
    _load_option_opening_fills,
    _position_theta_usdt,
    _position_tree_row_id,
    _position_unrealized_pnl_usdt,
    _reconcile_current_position_note_records,
    _inherit_position_history_notes,
    _prune_closed_current_position_notes,
    _format_protection_order_mode_label,
    _format_protection_order_price_detail,
    _format_protection_trigger_price_type,
    _resolve_protection_order_mode_value,
    _validate_protection_live_price_availability,
    _validate_protection_price_relationship,
    PROTECTION_ORDER_MODE_OPTIONS,
    PROTECTION_TRIGGER_SOURCE_OPTIONS,
)
from roll_terminal_qt.account_service import AccountFeedThread
from roll_terminal_qt.history_service import (
    FillHistoryFeedThread,
    OrderHistoryFeedThread,
    PositionHistoryFeedThread,
    load_local_fill_history,
    load_local_order_history,
    load_local_position_history_all,
)
from roll_terminal_qt.history_sync_manager import get_history_sync_manager
from roll_terminal_qt.incremental_views import keyed_row_delta
from roll_terminal_qt.option_strategy_window import (
    CandlestickChartView,
    OptionStrategyQtWindow,
    PositionPriceMarker,
    build_option_position_import_payload,
    position_marker_action_label,
)
from roll_terminal_qt.order_service import OrderFeedThread, OrderStatusView
from roll_terminal_qt.perf_metrics import measure_ui_step
from roll_terminal_qt.profile_access import ensure_profile_unlocked, load_profile_snapshots, profile_requires_password
from roll_terminal_qt.realtime_account_store import AccountRealtimeSnapshot, get_shared_realtime_account_store
from roll_terminal_qt.shared_order_store import SharedOrderSnapshot, get_shared_order_store
from roll_terminal_qt.runtime import load_runtime, profile_names


def _debug_log(message: str) -> None:
    stream = getattr(sys, "stdout", None)
    if stream is None:
        return
    try:
        stream.write(f"{message}\n")
        stream.flush()
    except Exception:
        return


def _build_optional_protection_notifier(profile_name: str | None) -> EmailNotifier | None:
    snapshot = load_notification_snapshot()
    if not bool(snapshot.get("enabled", False)):
        return None
    recipients = tuple(
        item.strip()
        for item in re.split(r"[,\n;]+", str(snapshot.get("recipient_emails", "")))
        if item.strip()
    )
    normalized_profile = (profile_name or "").strip()
    sender_overrides = dict(snapshot.get("api_sender_email_overrides", {}))
    sender_email = str(sender_overrides.get(normalized_profile, "")).strip() or str(snapshot.get("sender_email", "")).strip()
    notification_config = EmailNotificationConfig(
        enabled=bool(snapshot.get("enabled", False)),
        smtp_host=str(snapshot.get("smtp_host", "")).strip(),
        smtp_port=int(snapshot.get("smtp_port", 465) or 465),
        smtp_username=str(snapshot.get("smtp_username", "")).strip(),
        smtp_password=str(snapshot.get("smtp_password", "")),
        sender_email=sender_email,
        recipient_emails=recipients,
        sender_label=str(snapshot.get("sender_label", "")),
        use_ssl=bool(snapshot.get("use_ssl", True)),
        notify_trade_fills=bool(snapshot.get("notify_trade_fills", True)),
        notify_signals=bool(snapshot.get("notify_signals", True)),
        notify_errors=bool(snapshot.get("notify_errors", True)),
    )
    if not notification_config.enabled:
        return None
    return EmailNotifier(
        notification_config,
        logger=lambda message: append_log_line(f"[邮件 持仓保护] {message}"),
    )


POSITION_TYPE_OPTIONS: tuple[tuple[str, str], ...] = (
    ("全部类型", ""),
    ("交割合约 FUTURES", "FUTURES"),
    ("永续 SWAP", "SWAP"),
    ("期权 OPTION", "OPTION"),
)

ACCOUNT_RECORD_TYPE_OPTIONS: tuple[tuple[str, str], ...] = (
    ("全部类型", ""),
    ("现货 SPOT", "SPOT"),
    ("交割合约 FUTURES", "FUTURES"),
    ("永续 SWAP", "SWAP"),
    ("期权 OPTION", "OPTION"),
    ("其他", "OTHER"),
)

_PRIMARY_ORDER_INST_TYPES = frozenset({"SPOT", "FUTURES", "SWAP", "OPTION"})


def _inst_type_filter_matches(item_inst_type: str | None, selected_inst_type: str | None) -> bool:
    item_type = str(item_inst_type or "").strip().upper()
    selected_type = str(selected_inst_type or "").strip().upper()
    if not selected_type:
        return True
    if selected_type == "OTHER":
        return item_type not in _PRIMARY_ORDER_INST_TYPES
    return item_type == selected_type

POSITION_OPTION_SIDE_OPTIONS: tuple[tuple[str, str], ...] = (
    ("全部方向", ""),
    ("购", "购"),
    ("沽", "沽"),
    ("买购", "买购"),
    ("卖购", "卖购"),
    ("买沽", "买沽"),
    ("卖沽", "卖沽"),
)

def _current_order_view_source_kind(order: OrderStatusView) -> str:
    raw = order.raw if isinstance(order.raw, dict) else {}
    return str(raw.get("_source_kind") or "").strip().lower() or "normal"


def _current_order_view_source_label(order: OrderStatusView) -> str:
    raw = order.raw if isinstance(order.raw, dict) else {}
    feed_source = str(raw.get("_feed_source") or "").strip().lower()
    source_kind = _current_order_view_source_kind(order)
    if feed_source == "rest_pending" and source_kind == "algo":
        return "REST 算法"
    if feed_source == "rest_pending":
        return "REST pending"
    if source_kind == "algo":
        return "WS 当前算法"
    return "WS 当前"


_CURRENT_ORDER_TERMINAL_STATES = frozenset(
    {
        "canceled",
        "filled",
        "order_failed",
        "failed",
        "mmp_canceled",
    }
)


def _current_order_state_is_terminal(state: str | None) -> bool:
    return str(state or "").strip().lower() in _CURRENT_ORDER_TERMINAL_STATES


def _current_order_raw_decimal(raw: dict[str, object], *keys: str) -> Decimal | None:
    for key in keys:
        value = raw.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if not text:
            continue
        try:
            return Decimal(text)
        except Exception:
            continue
    return None


def _current_order_extract_tp_sl_fields(raw: dict[str, object]) -> dict[str, Decimal | str | None]:
    take_profit_trigger_price = _current_order_raw_decimal(raw, "tpTriggerPx", "takeProfitTriggerPrice")
    take_profit_order_price = _current_order_raw_decimal(raw, "tpOrdPx", "takeProfitOrdPx")
    take_profit_trigger_price_type = raw.get("tpTriggerPxType") or raw.get("takeProfitTriggerPxType")
    stop_loss_trigger_price = _current_order_raw_decimal(raw, "slTriggerPx", "stopLossTriggerPrice")
    stop_loss_order_price = _current_order_raw_decimal(raw, "slOrdPx", "stopLossOrdPx")
    stop_loss_trigger_price_type = raw.get("slTriggerPxType") or raw.get("stopLossTriggerPxType")
    attach_algo_orders = raw.get("attachAlgoOrds")
    if isinstance(attach_algo_orders, list):
        for item in attach_algo_orders:
            if not isinstance(item, dict):
                continue
            if take_profit_trigger_price is None:
                take_profit_trigger_price = _current_order_raw_decimal(item, "tpTriggerPx", "takeProfitTriggerPrice")
            if take_profit_order_price is None:
                take_profit_order_price = _current_order_raw_decimal(item, "tpOrdPx", "takeProfitOrdPx")
            if take_profit_trigger_price_type is None:
                take_profit_trigger_price_type = item.get("tpTriggerPxType") or item.get("takeProfitTriggerPxType")
            if stop_loss_trigger_price is None:
                stop_loss_trigger_price = _current_order_raw_decimal(item, "slTriggerPx", "stopLossTriggerPrice")
            if stop_loss_order_price is None:
                stop_loss_order_price = _current_order_raw_decimal(item, "slOrdPx", "stopLossOrdPx")
            if stop_loss_trigger_price_type is None:
                stop_loss_trigger_price_type = item.get("slTriggerPxType") or item.get("stopLossTriggerPxType")
    return {
        "take_profit_trigger_price": take_profit_trigger_price,
        "take_profit_order_price": take_profit_order_price,
        "take_profit_trigger_price_type": (
            str(take_profit_trigger_price_type).strip() if take_profit_trigger_price_type is not None else None
        ),
        "stop_loss_trigger_price": stop_loss_trigger_price,
        "stop_loss_order_price": stop_loss_order_price,
        "stop_loss_trigger_price_type": (
            str(stop_loss_trigger_price_type).strip() if stop_loss_trigger_price_type is not None else None
        ),
    }


def _current_order_view_to_trade_order_item(order: OrderStatusView) -> OkxTradeOrderItem:
    raw = dict(order.raw) if isinstance(order.raw, dict) else {}
    algo_id = str(raw.get("algoId") or "").strip() or None
    algo_cl_ord_id = str(raw.get("algoClOrdId") or "").strip() or None
    tp_sl = _current_order_extract_tp_sl_fields(raw)
    return OkxTradeOrderItem(
        source_kind=_current_order_view_source_kind(order),
        source_label=_current_order_view_source_label(order),
        created_time=order.created_time,
        update_time=order.update_time,
        inst_id=order.inst_id,
        inst_type=order.inst_type,
        side=order.side or None,
        pos_side=order.pos_side or None,
        td_mode=order.td_mode or None,
        ord_type=order.ord_type or None,
        state=order.state or None,
        price=order.price,
        size=order.size,
        filled_size=order.filled_size,
        avg_price=order.avg_price,
        order_id=order.ord_id or None,
        algo_id=algo_id,
        client_order_id=order.client_order_id or None,
        algo_client_order_id=algo_cl_ord_id or (order.client_order_id or None),
        pnl=_current_order_raw_decimal(raw, "pnl"),
        fee=_current_order_raw_decimal(raw, "fee", "actualFee", "fillFee"),
        fee_currency=(
            str(raw.get("feeCcy") or raw.get("actualFeeCcy") or raw.get("fillFeeCcy") or "").strip() or None
        ),
        reduce_only=order.reduce_only,
        trigger_price=_current_order_raw_decimal(raw, "triggerPx", "triggerPrice"),
        trigger_price_type=(str(raw.get("triggerPxType") or raw.get("triggerPriceType") or "").strip() or None),
        order_price=_current_order_raw_decimal(raw, "orderPx") or order.price,
        actual_price=_current_order_raw_decimal(raw, "actualPx", "avgPx", "fillPx") or order.avg_price,
        actual_size=_current_order_raw_decimal(raw, "actualSz", "accFillSz", "fillSz") or order.filled_size,
        actual_side=(str(raw.get("actualSide") or "").strip() or order.side or None),
        take_profit_trigger_price=tp_sl["take_profit_trigger_price"],
        take_profit_order_price=tp_sl["take_profit_order_price"],
        take_profit_trigger_price_type=tp_sl["take_profit_trigger_price_type"],
        stop_loss_trigger_price=tp_sl["stop_loss_trigger_price"],
        stop_loss_order_price=tp_sl["stop_loss_order_price"],
        stop_loss_trigger_price_type=tp_sl["stop_loss_trigger_price_type"],
        raw=raw,
    )


def _current_order_view_cancel_reference(order: OrderStatusView) -> str:
    return _trade_order_cancel_reference(_current_order_view_to_trade_order_item(order))


def _current_order_view_program_owner_label(order: OrderStatusView) -> str | None:
    return _trade_order_program_owner_label(_current_order_view_to_trade_order_item(order))


def _current_order_view_owner_display_label(order: OrderStatusView) -> str:
    return _current_order_view_program_owner_label(order) or "未识别来源"


def _current_order_cancel_result_failed(result: OkxOrderResult) -> bool:
    return str(result.s_code or "").strip() not in {"", "0"}


def _current_order_cancel_result_error_message(order: OrderStatusView, result: OkxOrderResult) -> str:
    cancel_id = _current_order_view_cancel_reference(order) or "-"
    s_code = str(result.s_code or "").strip() or "-"
    s_msg = str(result.s_msg or "").strip() or "accepted"
    return (
        f"{_current_order_view_source_label(order)} 撤单失败。\n\n"
        f"合约：{order.inst_id or '-'}\n"
        f"标识：{cancel_id}\n"
        f"返回：sCode={s_code} | sMsg={s_msg}"
    )


POSITION_COLUMNS: tuple[tuple[str, str, int, Qt.AlignmentFlag], ...] = (
    ("inst_type", "类型", 72, Qt.AlignmentFlag.AlignCenter),
    ("mgn_mode", "保证金模式", 92, Qt.AlignmentFlag.AlignCenter),
    ("time_value", "时间价值", 88, Qt.AlignmentFlag.AlignRight),
    ("time_value_usdt", "时间\n≈USDT", 58, Qt.AlignmentFlag.AlignRight),
    ("intrinsic_value", "内在价值", 88, Qt.AlignmentFlag.AlignRight),
    ("intrinsic_usdt", "内在\n≈USDT", 58, Qt.AlignmentFlag.AlignRight),
    ("bid_price", "买一价", 78, Qt.AlignmentFlag.AlignRight),
    ("bid_size", "买一量", 78, Qt.AlignmentFlag.AlignRight),
    ("bid_usdt", "买一\n≈USDT", 58, Qt.AlignmentFlag.AlignRight),
    ("ask_price", "卖一价", 78, Qt.AlignmentFlag.AlignRight),
    ("ask_size", "卖一量", 78, Qt.AlignmentFlag.AlignRight),
    ("ask_usdt", "卖一\n≈USDT", 58, Qt.AlignmentFlag.AlignRight),
    ("mark", "标记价", 84, Qt.AlignmentFlag.AlignRight),
    ("mark_usdt", "标记\n≈USDT", 58, Qt.AlignmentFlag.AlignRight),
    ("avg", "开仓价", 84, Qt.AlignmentFlag.AlignRight),
    ("avg_usdt", "开仓\n≈USDT", 58, Qt.AlignmentFlag.AlignRight),
    ("open_value_usdt", "开仓价值\n≈USDT", 88, Qt.AlignmentFlag.AlignRight),
    ("option_premium", "期权权利金", 120, Qt.AlignmentFlag.AlignRight),
    ("break_even", "保本价格", 96, Qt.AlignmentFlag.AlignRight),
    ("pos", "持仓量", 170, Qt.AlignmentFlag.AlignRight),
    ("pos_contracts", "持仓张数", 100, Qt.AlignmentFlag.AlignRight),
    ("option_side", "买购:卖购 | 买沽:卖沽", 170, Qt.AlignmentFlag.AlignCenter),
    ("upl", "浮盈亏", 168, Qt.AlignmentFlag.AlignRight),
    ("upl_usdt", "浮盈\n≈USDT", 58, Qt.AlignmentFlag.AlignRight),
    ("realized", "已实现盈亏", 118, Qt.AlignmentFlag.AlignRight),
    ("realized_usdt", "已实现\n≈USDT", 68, Qt.AlignmentFlag.AlignRight),
    ("estimated_close_fee", "预估平仓\n手续费", 108, Qt.AlignmentFlag.AlignRight),
    ("market_value", "市值", 160, Qt.AlignmentFlag.AlignRight),
    ("liq", "强平价", 92, Qt.AlignmentFlag.AlignRight),
    ("mgn_ratio", "保证金率", 88, Qt.AlignmentFlag.AlignRight),
    ("imr", "初始保证金", 100, Qt.AlignmentFlag.AlignRight),
    ("mmr", "维持保证金", 100, Qt.AlignmentFlag.AlignRight),
    ("delta", "Delta(PA)\n持仓", 82, Qt.AlignmentFlag.AlignRight),
    ("gamma", "Gamma(PA)\n持仓", 82, Qt.AlignmentFlag.AlignRight),
    ("vega", "Vega(PA)\n持仓", 82, Qt.AlignmentFlag.AlignRight),
    ("theta", "Theta(PA)\n持仓", 108, Qt.AlignmentFlag.AlignRight),
    ("theta_usdt", "持仓Theta\n≈USDT", 66, Qt.AlignmentFlag.AlignRight),
    ("note", "备注", 200, Qt.AlignmentFlag.AlignLeft),
)

_POSITION_TREE_COLUMN_INDEX = {
    column_id: index for index, (column_id, _heading, _width, _alignment) in enumerate(POSITION_COLUMNS, start=1)
}
_COMPACT_USDT_COLUMN_IDS = {
    "time_value_usdt", "intrinsic_usdt", "bid_usdt", "ask_usdt", "mark_usdt",
    "avg_usdt", "upl_usdt", "realized_usdt", "theta_usdt",
}
_APPROX_USDT_COLUMN_IDS = _COMPACT_USDT_COLUMN_IDS | {"open_value_usdt"}
_POSITION_OPEN_VALUE_TOOLTIPS = {
    "open_value_usdt": "期权开仓成交的原始权利金，按成交时价格近似折合 USDT，部分平仓后保留。成交记录不足时显示 —。",
    "option_premium": "本轮期权持仓的累计开仓权利金，不含手续费；卖方显示收，买方显示付。成交记录不足时显示 —。",
}
_OPTION_ONLY_COLUMN_IDS = {
    "option_premium", "bid_size", "bid_usdt", "ask_price", "ask_usdt",
}


def _position_delta_is_displayable(position: OkxPosition) -> bool:
    if str(position.inst_type or "").strip().upper() != "SWAP":
        return True
    base = str(position.inst_id or "").split("-", 1)[0].strip().upper()
    return base in {"BTC", "ETH"}
_POSITION_POSITIVE_COLOR = "#13803d"
_POSITION_NEGATIVE_COLOR = "#c23b3b"
_POSITION_TIME_INTRINSIC_COLOR = "#7c3aed"
_POSITION_BID_ASK_COLOR = "#d97706"
_POSITION_MARK_AVG_COLOR = "#2563eb"
_POSITION_APPROX_USDT_COLOR = "#0f6b78"


def _position_pnl_color(value: object) -> QColor | None:
    if not isinstance(value, Decimal) or not value.is_finite() or value == 0:
        return None
    return QColor(_POSITION_POSITIVE_COLOR if value > 0 else _POSITION_NEGATIVE_COLOR)


def _apply_position_pnl_colors(item: QTreeWidgetItem, values: dict[str, object]) -> None:
    for column_id in ("upl", "upl_usdt", "realized", "theta_usdt"):
        color = _position_pnl_color(values.get(column_id))
        if color is not None:
            item.setForeground(_POSITION_TREE_COLUMN_INDEX[column_id], color)


def _format_position_quote_size(ticker: object | None, *, side: str) -> str:
    raw = getattr(ticker, "raw", None)
    if not isinstance(raw, dict):
        return "-"
    raw_key = "bidSz" if side == "bid" else "askSz"
    value = raw.get(raw_key)
    if value in (None, ""):
        return "-"
    try:
        amount = Decimal(str(value))
    except Exception:
        return "-"
    if not amount.is_finite():
        return "-"
    return format(amount.normalize(), "f")


def _format_trimmed_realized_pnl(position: OkxPosition) -> str:
    value = position.realized_pnl
    if not isinstance(value, Decimal) or not value.is_finite():
        return "-"
    currency = _infer_upl_currency(position)
    if currency in {"USDT", "USD", "USDC"}:
        text = format_decimal_fixed(value, 2)
    elif getattr(position, "inst_type", "") == "FUTURES" and currency == "BTC":
        text = format_decimal_fixed(value, 6)
    else:
        text = format_decimal(value)
    if value > 0:
        text = f"+{text}"
    return f"{text} {currency}" if currency else text


def _position_margin_ratio_display(position: OkxPosition) -> str:
    if str(position.mgn_mode or "").strip().lower() == "cross":
        return ""
    return _format_ratio(position.margin_ratio, places=2)


def _account_margin_ratio_summary(
    overview: object | None,
    positions: list[OkxPosition],
) -> tuple[str, str]:
    raw = getattr(overview, "raw", None)
    raw = raw if isinstance(raw, dict) else {}
    account_ratio = _current_order_raw_decimal(raw, "mgnRatio")
    if account_ratio is not None and account_ratio.is_finite():
        return _format_ratio(account_ratio, places=2), "OKX 账户级保证金率"

    detail_rows: list[tuple[str, Decimal]] = []
    details = raw.get("details")
    if isinstance(details, list):
        for detail in details:
            if not isinstance(detail, dict):
                continue
            ratio = _current_order_raw_decimal(detail, "mgnRatio")
            if ratio is not None and ratio.is_finite():
                detail_rows.append((str(detail.get("ccy") or "账户").strip(), ratio))
    if detail_rows:
        unique_ratios = {ratio for _currency, ratio in detail_rows}
        if len(unique_ratios) == 1:
            return _format_ratio(detail_rows[0][1], places=2), "各保证金币种的保证金率相同"
        tooltip = "；".join(
            f"{currency} {_format_ratio(ratio, places=2)}" for currency, ratio in detail_rows
        )
        return "按币种", tooltip

    cross_rows = [
        (position.inst_id, position.margin_ratio)
        for position in positions
        if str(position.mgn_mode or "").strip().lower() == "cross"
        and isinstance(position.margin_ratio, Decimal)
        and position.margin_ratio.is_finite()
    ]
    if cross_rows:
        unique_ratios = {ratio for _inst_id, ratio in cross_rows}
        if len(unique_ratios) == 1:
            return _format_ratio(cross_rows[0][1], places=2), "OKX 返回的全仓仓位保证金率一致"
        tooltip = "；".join(
            f"{inst_id} {_format_ratio(ratio, places=2)}" for inst_id, ratio in cross_rows
        )
        return "多项", tooltip
    return "-", "当前账户模式未提供账户级保证金率"


def _position_display_foreground_colors(
    *,
    time_value_text: str,
    intrinsic_value_text: str,
    bid_price_text: str,
    ask_price_text: str,
    mark_price_text: str,
    avg_price_text: str,
    break_even_text: str,
    market_value_text: str,
    unrealized_pnl: Decimal | None,
) -> dict[str, QColor]:
    colors: dict[str, QColor] = {}
    for column_id, text, color in (
        ("time_value", time_value_text, _POSITION_TIME_INTRINSIC_COLOR),
        ("intrinsic_value", intrinsic_value_text, _POSITION_TIME_INTRINSIC_COLOR),
        ("bid_price", bid_price_text, _POSITION_BID_ASK_COLOR),
        ("ask_price", ask_price_text, _POSITION_BID_ASK_COLOR),
        ("mark", mark_price_text, _POSITION_MARK_AVG_COLOR),
        ("avg", avg_price_text, _POSITION_MARK_AVG_COLOR),
    ):
        if text.strip() not in {"", "-", "--"}:
            colors[column_id] = QColor(color)
    if unrealized_pnl is not None:
        if unrealized_pnl > 0:
            pnl_color = QColor(_POSITION_POSITIVE_COLOR)
        elif unrealized_pnl < 0:
            pnl_color = QColor(_POSITION_NEGATIVE_COLOR)
        else:
            pnl_color = None
        if pnl_color is not None and market_value_text.strip() not in {"", "-", "--"}:
            colors["market_value"] = pnl_color
        if pnl_color is not None and break_even_text.strip() not in {"", "-", "--"}:
            colors["break_even"] = pnl_color
    return colors


def _position_is_short(position: object) -> bool:
    pos_side = str(getattr(position, "pos_side", "") or "").strip().lower()
    if pos_side == "short":
        return True
    if pos_side == "long":
        return False
    return Decimal(str(getattr(position, "position", "0") or "0")) < 0


def _break_even_taker_fee_rate(profile: dict[str, str], *, inst_type: str) -> Decimal:
    is_option = str(inst_type or "").strip().upper() == "OPTION"
    fee_key = "option_taker_fee_rate" if is_option else "futures_taker_fee_rate"
    configured = profile.get(fee_key)
    # Older API profiles did not store a separate option fee. Keep their
    # existing futures-rate fallback while using the option rate whenever it
    # is configured.
    if is_option and not str(configured or "").strip():
        configured = profile.get("futures_taker_fee_rate")
    default_rate = "0.0300" if is_option else "0.0360"
    raw = str(configured or default_rate).strip()
    try:
        return max(Decimal(raw) / Decimal("100"), Decimal("0"))
    except Exception:
        return Decimal("0.00030") if is_option else Decimal("0.00036")


def _futures_r_target_price(
    entry_price: Decimal,
    reference_stop_price: Decimal,
    multiple: Decimal,
    fee_rate: Decimal,
    *,
    direction: str,
    inverse: bool,
) -> tuple[Decimal, Decimal, Decimal]:
    """Return (target before fees, price after both fees, R distance)."""
    if entry_price <= 0 or reference_stop_price <= 0 or multiple < 0:
        raise ValueError("开仓价、参考止损价必须大于 0，R 倍数不能小于 0。")
    if direction == "long":
        if reference_stop_price >= entry_price:
            raise ValueError("多头参考止损价必须低于开仓均价。")
        distance = entry_price - reference_stop_price
        target = entry_price + multiple * distance
    elif direction == "short":
        if reference_stop_price <= entry_price:
            raise ValueError("空头参考止损价必须高于开仓均价。")
        distance = reference_stop_price - entry_price
        target = entry_price - multiple * distance
    else:
        raise ValueError("无法识别持仓方向。")
    if target <= 0:
        raise ValueError("R 倍数对应的目标价不大于 0。")
    rate = max(fee_rate, Decimal("0"))
    if inverse:
        # Coin-margined contract PnL and fees settle in the base coin.
        denominator = (Decimal("1") / target - rate / entry_price) if direction == "long" else (Decimal("1") / target + rate / entry_price)
        numerator = Decimal("1") + rate if direction == "long" else Decimal("1") - rate
        if denominator <= 0 or numerator <= 0:
            raise ValueError("币本位双向手续费无法求出有效目标价。")
        adjusted = numerator / denominator
    elif direction == "long":
        denominator = Decimal("1") - rate
        if denominator <= 0:
            raise ValueError("平仓手续费率过高，无法计算目标价。")
        adjusted = (entry_price * (Decimal("1") + rate) + multiple * distance) / denominator
    else:
        denominator = Decimal("1") + rate
        adjusted = (entry_price * (Decimal("1") - rate) - multiple * distance) / denominator
    if adjusted <= 0:
        raise ValueError("扣除双向手续费后目标价不大于 0。")
    return target, adjusted, distance


_OPTION_PREMIUM_FEE_CAP_RATE = Decimal("0.07")


def _option_fee_per_premium_unit(premium: Decimal, fee_rate: Decimal) -> Decimal:
    """Return the OKX option fee expressed as premium per underlying unit.

    OKX charges min(fee rate, 7% * option premium) before multiplying it by
    the contract multiplier, contract value, and contract count.
    """
    if premium <= 0:
        return Decimal("0")
    return min(max(fee_rate, Decimal("0")), _OPTION_PREMIUM_FEE_CAP_RATE * premium)


def _option_premium_before_close_fee(required_after_close_fee: Decimal, fee_rate: Decimal) -> Decimal:
    """Invert ``premium + option_fee(premium)`` using OKX's 7% fee cap."""
    if required_after_close_fee <= 0:
        raise ValueError("扣除开仓手续费后的目标金额不大于 0。")
    normalized_rate = max(fee_rate, Decimal("0"))
    if normalized_rate <= 0:
        return required_after_close_fee
    capped_candidate = required_after_close_fee / (Decimal("1") + _OPTION_PREMIUM_FEE_CAP_RATE)
    if _OPTION_PREMIUM_FEE_CAP_RATE * capped_candidate <= normalized_rate:
        return capped_candidate
    return required_after_close_fee - normalized_rate


def _option_premium_after_close_fee_reserve(required_before_close_fee: Decimal, fee_rate: Decimal) -> Decimal:
    """Invert ``premium - option_fee(premium)`` using OKX's 7% fee cap.

    A long option close is a sell.  The premium received after the closing fee
    must still cover the requested target plus the opening fee already paid.
    """
    if required_before_close_fee <= 0:
        raise ValueError("扣除平仓手续费前的目标金额不大于 0。")
    normalized_rate = max(fee_rate, Decimal("0"))
    if normalized_rate <= 0:
        return required_before_close_fee
    capped_candidate = required_before_close_fee / (Decimal("1") - _OPTION_PREMIUM_FEE_CAP_RATE)
    if _OPTION_PREMIUM_FEE_CAP_RATE * capped_candidate <= normalized_rate:
        return capped_candidate
    return required_before_close_fee + normalized_rate


def _selected_position_close_fraction(position: OkxPosition, close_size: Decimal | None) -> Decimal:
    """Return the fraction of the whole position that this order will close."""
    raw_position = getattr(position, "position", None)
    if raw_position is None:
        return Decimal("1")
    total_size = abs(raw_position)
    if close_size is None or close_size <= 0 or total_size <= 0:
        return Decimal("1")
    fraction = close_size / total_size
    if fraction <= 0:
        return Decimal("1")
    return min(fraction, Decimal("1"))


def _snap_option_price_to_tick_bands(
    price: Decimal,
    tick_bands: list[OptionTickBand],
    rounding: str,
) -> Decimal:
    """Round an option premium by the live OKX tick band that contains it."""
    if price <= 0:
        raise ValueError("期权委托价格必须大于 0。")
    ordered_bands = sorted(tick_bands, key=lambda band: band.min_price)
    if not ordered_bands:
        raise ValueError("OKX 未返回有效的期权最小变动价格分档。")
    for index, band in enumerate(ordered_bands):
        is_last_band = index == len(ordered_bands) - 1
        if price < band.min_price:
            continue
        if band.max_price is None or price <= band.max_price or is_last_band:
            rounded = snap_to_increment(price, band.tick_size, rounding)
            if rounded <= 0:
                raise ValueError("按 OKX 期权最小变动价格取整后委托价不大于 0。")
            return rounded
    raise ValueError(f"委托价 {format_decimal(price)} 未落入 OKX 返回的期权价格分档。")


def _option_position_premium_notional(position: OkxPosition, instrument: Instrument | None) -> Decimal | None:
    if position.inst_type != "OPTION" or instrument is None:
        return None
    contract_value, _contract_currency = _position_contract_value_snapshot(position, instrument)
    if contract_value is None or contract_value <= 0:
        return None
    multiplier = instrument.ct_mult if instrument.ct_mult is not None and instrument.ct_mult > 0 else Decimal("1")
    contracts = abs(position.position)
    notional = contracts * contract_value * multiplier
    return notional if notional > 0 else None


def _option_open_fee_per_premium_unit(
    position: OkxPosition,
    instrument: Instrument | None,
    *,
    open_price: Decimal,
    fallback_fee_rate: Decimal,
) -> Decimal:
    """Use OKX's actual position fee when available, otherwise its fee rule."""
    raw = position.raw if isinstance(position.raw, dict) else {}
    actual_fee = _current_order_raw_decimal(raw, "fee")
    notional = _option_position_premium_notional(position, instrument)
    if actual_fee is not None and actual_fee != 0 and notional is not None:
        # The position API can report accumulated fees. A single option opening
        # fee cannot exceed OKX's 7%-of-premium cap, so do not let an accumulated
        # or stale fee value make high-profit targets mathematically impossible.
        actual_rate = abs(actual_fee) / notional
        maximum_rate = _OPTION_PREMIUM_FEE_CAP_RATE * open_price
        return min(actual_rate, maximum_rate)
    return _option_fee_per_premium_unit(open_price, fallback_fee_rate)


def _position_close_price(position: OkxPosition, ticker: object | None) -> Decimal | None:
    """Estimate the execution price using the quote on the side needed to close."""
    if ticker is not None:
        quote = getattr(ticker, "ask" if _position_is_short(position) else "bid", None)
        if isinstance(quote, Decimal) and quote > 0:
            return quote
    for candidate in (position.mark_price, position.last_price, position.avg_price):
        if isinstance(candidate, Decimal) and candidate > 0:
            return candidate
    return None


def _position_estimated_close_fee_snapshot(
    position: OkxPosition,
    instrument: Instrument | None,
    ticker: object | None,
    *,
    fee_rate: Decimal,
) -> tuple[Decimal | None, str | None]:
    """Return estimated closing fee in the instrument's fee currency.

    For options this follows OKX's rule:
    min(fee rate * contract value, 7% * option premium * contract value).
    """
    if position.position == 0:
        return None, None
    contract_value, contract_currency = _position_contract_value_snapshot(position, instrument)
    if contract_value is None or contract_value <= 0 or not contract_currency:
        return None, None
    multiplier = AccountPositionsHomeWidget._position_contract_multiplier(instrument)
    contracts = abs(position.position)
    notional = contracts * contract_value * multiplier
    if notional <= 0:
        return None, None
    rate = max(fee_rate, Decimal("0"))
    currency = contract_currency.strip().upper()

    # Linear perpetual/futures contracts settle against the quote currency.
    # Prefer the instrument id and close price here instead of trusting a
    # stale/mismatched cached ctValCcy (which could otherwise turn a DOGE/USDT
    # fee into a nonsensical BTC amount).
    inst_parts = str(position.inst_id or "").strip().upper().split("-")
    quote_currency = inst_parts[1] if len(inst_parts) > 1 else ""
    if position.inst_type in {"SWAP", "FUTURES"} and quote_currency in {"USDT", "USDC"}:
        close_price = _position_close_price(position, ticker)
        if close_price is None:
            return None, None
        notional_usdt = notional if currency in {"USDT", "USDC"} else notional * close_price
        return rate * notional_usdt, "USDT"

    if position.inst_type == "OPTION":
        close_price = _position_close_price(position, ticker)
        if close_price is None:
            return None, None
        rate_fee = rate * notional
        premium_cap_fee = Decimal("0.07") * close_price * notional
        return min(rate_fee, premium_cap_fee), currency

    # Inverse USD-margined contracts charge the fee in the underlying coin.
    close_price = _position_close_price(position, ticker)
    if currency == "USD" and position.inst_type in {"SWAP", "FUTURES"}:
        if close_price is None:
            return None, None
        asset_symbol = str(position.inst_id or "").strip().upper().split("-", 1)[0] or "币"
        return rate * notional / close_price, asset_symbol
    return rate * notional, currency


def _estimated_close_fee_usdt(
    position: OkxPosition,
    instrument: Instrument | None,
    ticker: object | None,
    upl_usdt_prices: dict[str, Decimal],
    *,
    fee_rate: Decimal,
) -> Decimal | None:
    fee, currency = _position_estimated_close_fee_snapshot(
        position,
        instrument,
        ticker,
        fee_rate=fee_rate,
    )
    if fee is None or not currency:
        return None
    normalized_currency = currency.strip().upper()
    if normalized_currency in {"USDT", "USDC", "USD"}:
        return fee
    conversion = upl_usdt_prices.get(normalized_currency)
    if conversion is None or conversion <= 0:
        inst_parts = str(position.inst_id or "").strip().upper().split("-")
        quote_currency = inst_parts[1] if len(inst_parts) > 1 else ""
        if quote_currency in {"USD", "USDT", "USDC"}:
            conversion = _position_close_price(position, ticker)
    if conversion is None or conversion <= 0:
        return None
    return fee * conversion


def _format_estimated_close_fee_amount(value: Decimal) -> str:
    """Display fee amounts with at most eight decimal places."""
    rounded = value.quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)
    return format_decimal(rounded)


def _format_estimated_close_fee_usdt_amount(value: Decimal) -> str:
    """Display the USDT equivalent as an integer in the holdings table."""
    rounded = value.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return format_decimal_fixed(rounded, places=0)


def _format_estimated_close_fee(
    position: OkxPosition,
    instrument: Instrument | None,
    ticker: object | None,
    upl_usdt_prices: dict[str, Decimal],
    *,
    fee_rate: Decimal,
) -> str:
    if position.inst_type in {"OPTION", "SWAP", "FUTURES"}:
        usdt_fee = _estimated_close_fee_usdt(
            position,
            instrument,
            ticker,
            upl_usdt_prices,
            fee_rate=fee_rate,
        )
        if usdt_fee is None:
            return "-"
        return f"{_format_estimated_close_fee_usdt_amount(usdt_fee)} USDT"

    fee, currency = _position_estimated_close_fee_snapshot(
        position,
        instrument,
        ticker,
        fee_rate=fee_rate,
    )
    if fee is None or currency is None:
        return "-"
    native_amount = (
        _format_estimated_close_fee_usdt_amount(fee)
        if currency == "USDT"
        else _format_estimated_close_fee_amount(fee)
    )
    native_text = f"{native_amount} {currency}"
    if currency in {"USDT", "USD", "USDC"}:
        return native_text
    conversion = upl_usdt_prices.get(currency)
    if conversion is None or conversion <= 0:
        return native_text
    usdt_text = _format_estimated_close_fee_usdt_amount(fee * conversion)
    return f"{native_text}（≈{usdt_text} USDT）"


def _format_group_estimated_close_fee(
    positions: list[OkxPosition],
    position_instruments: dict[str, Instrument],
    position_tickers: dict[str, object],
    upl_usdt_prices: dict[str, Decimal],
    *,
    fee_rate_for: Callable[[str], Decimal],
) -> str:
    totals: dict[str, Decimal] = {}
    for position in positions:
        if position.inst_type in {"OPTION", "SWAP", "FUTURES"}:
            usdt_fee = _estimated_close_fee_usdt(
                position,
                position_instruments.get(position.inst_id),
                position_tickers.get(position.inst_id),
                upl_usdt_prices,
                fee_rate=fee_rate_for(position.inst_type),
            )
            if usdt_fee is not None:
                totals["USDT"] = totals.get("USDT", Decimal("0")) + usdt_fee
            continue
        fee, currency = _position_estimated_close_fee_snapshot(
            position,
            position_instruments.get(position.inst_id),
            position_tickers.get(position.inst_id),
            fee_rate=fee_rate_for(position.inst_type),
        )
        if fee is not None and currency:
            totals[currency] = totals.get(currency, Decimal("0")) + fee
    if not totals:
        return "-"
    parts: list[str] = []
    for currency in sorted(totals):
        fee = totals[currency]
        native_amount = (
            _format_estimated_close_fee_usdt_amount(fee)
            if currency == "USDT"
            else _format_estimated_close_fee_amount(fee)
        )
        text = f"{native_amount} {currency}"
        if currency not in {"USDT", "USD", "USDC"}:
            conversion = upl_usdt_prices.get(currency)
            if conversion is not None and conversion > 0:
                text = f"{text}（≈{_format_estimated_close_fee_usdt_amount(fee * conversion)} USDT）"
        parts.append(text)
    return " / ".join(parts)


def _position_break_even_price(
    position: object,
    upl_usdt_prices: dict[str, Decimal],
    *,
    fee_rate: Decimal,
    instrument: Instrument | None = None,
) -> Decimal | None:
    """Return the exit price that offsets realized PnL and the closing fee."""
    inst_type = str(getattr(position, "inst_type", "") or "").strip().upper()
    avg_price = getattr(position, "avg_price", None)
    if not isinstance(avg_price, Decimal) or avg_price <= 0:
        return None
    close_fee_rate = max(fee_rate, Decimal("0"))
    is_short = _position_is_short(position)
    if inst_type in {"SWAP", "FUTURES"}:
        inst_parts = str(getattr(position, "inst_id", "") or "").strip().upper().split("-")
        if len(inst_parts) < 3:
            return None
        base_ccy, quote_ccy = inst_parts[0], inst_parts[1]
        contracts = abs(getattr(position, "position", Decimal("0")) or Decimal("0"))
        if contracts <= 0:
            return None
        realized_pnl = getattr(position, "realized_pnl", None)
        realized_pnl = realized_pnl if isinstance(realized_pnl, Decimal) else Decimal("0")
        contract_value, contract_ccy = _position_contract_value_snapshot(position, instrument)
        contract_multiplier = AccountPositionsHomeWidget._position_contract_multiplier(instrument)
        if contract_value is None or contract_value <= 0 or contract_multiplier <= 0:
            return None
        contract_notional = contracts * contract_value * contract_multiplier

        # Linear USDT/USDC contracts settle PnL in quote currency. OKX's
        # realizedPnl is already net of accumulated fees/funding, so only the
        # remaining position's PnL and its projected closing fee belong here.
        if quote_ccy in {"USDT", "USDC"} and str(contract_ccy or "").upper() == base_ccy:
            base_quantity = contract_notional
            if base_quantity <= 0:
                return None
            if is_short:
                denominator = base_quantity * (Decimal("1") + close_fee_rate)
                numerator = base_quantity * avg_price + realized_pnl
            else:
                denominator = base_quantity * (Decimal("1") - close_fee_rate)
                numerator = base_quantity * avg_price - realized_pnl
            return numerator / denominator if denominator > 0 and numerator > 0 else None

        # Inverse USD contracts settle PnL and fees in the underlying coin.
        if quote_ccy == "USD" and str(contract_ccy or "").upper() in {"USD", ""}:
            if is_short:
                denominator = contract_notional / avg_price - realized_pnl
                numerator = contract_notional * (Decimal("1") - close_fee_rate)
            else:
                denominator = contract_notional / avg_price + realized_pnl
                numerator = contract_notional * (Decimal("1") + close_fee_rate)
            return numerator / denominator if denominator > 0 and numerator > 0 else None
        return None
    if inst_type != "OPTION":
        return None
    parts = str(getattr(position, "inst_id", "") or "").strip().upper().split("-")
    if len(parts) < 5:
        return None
    try:
        strike = Decimal(parts[3])
    except Exception:
        return None
    option_kind = parts[4]
    asset = parts[0]
    premium = avg_price
    margin_ccy = str(getattr(position, "margin_ccy", "") or "").strip().upper()
    if margin_ccy not in {"USDT", "USD", "USDC"}:
        underlying_price = upl_usdt_prices.get(asset)
        if underlying_price is None or underlying_price <= 0:
            return None
        premium *= underlying_price
    two_way_fee_rate = close_fee_rate * Decimal("2")
    premium_with_fee = premium * (Decimal("1") + two_way_fee_rate)
    if option_kind == "C":
        return strike + premium_with_fee if not is_short else strike + premium * (Decimal("1") - two_way_fee_rate)
    if option_kind == "P":
        return strike - premium_with_fee if not is_short else strike - premium * (Decimal("1") - two_way_fee_rate)
    return None


def _position_break_even_display_places(
    position: object,
    instrument: Instrument | None,
    price: Decimal | None,
) -> int:
    """Keep integer display for normal prices, but preserve sub-unit prices."""
    if price is None or abs(price) >= 1:
        return 0
    if str(getattr(position, "inst_type", "") or "").strip().upper() not in {"SWAP", "FUTURES"}:
        return 0
    tick_size = getattr(instrument, "tick_size", None)
    if isinstance(tick_size, Decimal) and tick_size > 0:
        return max(0, -tick_size.normalize().as_tuple().exponent)
    return 8


def _group_row_values_with_break_even(group_type: str, metrics: dict[str, object]) -> tuple[str, ...]:
    values = list(_build_group_row_values(group_type, metrics))
    realized = metrics.get("realized")
    realized_currency = str(metrics.get("pnl_currency") or "").strip().upper()
    if isinstance(realized, Decimal) and realized_currency:
        group_realized_places = {"BTC": 6, "ETH": 5, "USDT": 2, "USD": 2, "USDC": 2}
        places = group_realized_places.get(realized_currency)
        realized_text = format_decimal_fixed(realized, places) if places is not None else format_decimal(realized)
        if realized > 0:
            realized_text = f"+{realized_text}"
        values[20] = f"{realized_text} {realized_currency}"
    values[14:14] = ["--", "--"]
    values.insert(17, "--")
    values.insert(18, "--")
    values.insert(26, str(metrics.get("estimated_close_fee") or "--"))
    for index in (16, 19, 20):
        values[index] = "--"
    return tuple(values)

DEFAULT_VISIBLE_COLUMNS: tuple[str, ...] = (
    "inst_type",
    "mgn_mode",
    "mark",
    "mark_usdt",
    "avg",
    "avg_usdt",
    "open_value_usdt",
    "break_even",
    "pos",
    "pos_contracts",
    "option_side",
    "upl",
    "upl_usdt",
    "realized",
    "market_value",
    "liq",
    "mgn_ratio",
    "imr",
    "mmr",
    "delta",
    "gamma",
    "vega",
    "theta",
    "theta_usdt",
    "note",
)

# Qt 账户持仓页默认可见列，作为软件生成的默认设置。
DEFAULT_VISIBLE_COLUMNS: tuple[str, ...] = (
    "ask_price",
    "ask_usdt",
    "avg",
    "avg_usdt",
    "bid_price",
    "bid_usdt",
    "delta",
    "gamma",
    "intrinsic_usdt",
    "intrinsic_value",
    "mark",
    "mark_usdt",
    "market_value",
    "mgn_ratio",
    "note",
    "open_value_usdt",
    "option_premium",
    "break_even",
    "option_side",
    "pos",
    "pos_contracts",
    "realized",
    "estimated_close_fee",
    "theta",
    "theta_usdt",
    "time_value",
    "time_value_usdt",
    "upl",
    "upl_usdt",
    "vega",
)

# Default widths promoted from the current holdings-table layout.
DEFAULT_TREE_LABEL_WIDTH = 331
DEFAULT_TREE_COLUMN_WIDTHS: dict[str, int] = {
    "inst_type": 72,
    "mgn_mode": 92,
    "time_value": 74,
    "time_value_usdt": 77,
    "intrinsic_value": 70,
    "intrinsic_usdt": 80,
    "bid_price": 78,
    "bid_size": 78,
    "bid_usdt": 58,
    "ask_price": 76,
    "ask_size": 78,
    "ask_usdt": 58,
    "mark": 88,
    "mark_usdt": 58,
    "avg": 113,
    "avg_usdt": 58,
    "open_value_usdt": 115,
    "option_premium": 120,
    "break_even": 77,
    "pos": 153,
    "pos_contracts": 100,
    "option_side": 173,
    "upl": 221,
    "upl_usdt": 70,
    "realized": 145,
    "realized_usdt": 68,
    "estimated_close_fee": 81,
    "market_value": 220,
    "liq": 92,
    "mgn_ratio": 64,
    "imr": 100,
    "mmr": 100,
    "delta": 90,
    "gamma": 69,
    "vega": 70,
    "theta": 87,
    "theta_usdt": 66,
    "note": 1230,
}


def _format_account_level_text(value: str | None) -> str:
    text = str(value or "").strip()
    if not text:
        return "-"
    mapping = {
        "1": "简单交易",
        "2": "单币种保证金",
        "3": "跨币种保证金",
        "4": "组合保证金",
    }
    return mapping.get(text, text)


def _format_account_position_mode_text(value: str | None) -> str:
    text = str(value or "").strip().lower()
    if not text:
        return "-"
    if text == "net":
        return "净持仓 net"
    if text in {"long_short", "long/short", "long_short_mode"}:
        return "双向持仓 long/short"
    return text


def _format_greeks_type_text(value: str | None) -> str:
    text = str(value or "").strip().upper()
    return text or "-"


def _format_bool_text(value: bool | None) -> str:
    if value is None:
        return "-"
    return "是" if value else "否"

ORDER_SOURCE_FILTER_OPTIONS: tuple[tuple[str, str], ...] = (
    ("全部来源", ""),
    ("普通委托", "normal"),
    ("算法委托", "algo"),
    ("WS 当前", "ws"),
)

ORDER_STATE_FILTER_OPTIONS: tuple[tuple[str, str], ...] = (
    ("全部状态", ""),
    ("等待成交", "live"),
    ("部分成交", "partially_filled"),
    ("已成交", "filled"),
    ("已撤单", "canceled"),
    ("失败", "order_failed"),
)

HISTORY_FILL_SIDE_FILTER_OPTIONS: tuple[tuple[str, str], ...] = (
    ("全部方向", ""),
    ("买入", "buy"),
    ("卖出", "sell"),
    ("多头", "long"),
    ("空头", "short"),
)

HISTORY_MARGIN_MODE_FILTER_OPTIONS: tuple[tuple[str, str], ...] = (
    ("全部模式", ""),
    ("全仓", "cross"),
    ("逐仓", "isolated"),
    ("现金", "cash"),
)


def _history_expiry_filter_matches(inst_id: str, expiry_filter: str) -> bool:
    text = expiry_filter.strip().upper().strip("-")
    if not text:
        return True
    normalized = inst_id.strip().upper().strip("-")
    if normalized.startswith(text):
        return True
    parts = normalized.split("-")
    if len(parts) >= 3 and re.fullmatch(r"\d{6,8}", parts[2] or ""):
        expiry = parts[2]
        family_prefix = f"{parts[0]}-{parts[1]}-{expiry}"
        return expiry.startswith(text) or family_prefix.startswith(text)
    return False


POSITION_KLINE_BAR_OPTIONS: tuple[tuple[str, str], ...] = (
    ("15分钟", "15m"),
    ("1小时", "1H"),
    ("4小时", "4H"),
    ("1天", "1D"),
)


def _position_mark_candle_cache_key(inst_id: str) -> str:
    """Keep option mark-price candles separate from trade-price candles."""
    return f"{inst_id.strip().upper()}::MARK"


def _is_expired_option_inst_id(inst_id: str) -> bool:
    parts = str(inst_id or "").strip().upper().split("-")
    if len(parts) != 5 or parts[1] != "USD" or parts[-1] not in {"C", "P"}:
        return False
    try:
        expiry_date = datetime.strptime(parts[2], "%y%m%d").date()
    except ValueError:
        return False
    return expiry_date < datetime.now().date()


def _format_trade_order_size_with_coin(item: object, instruments: dict[str, object], *, filled: bool) -> str:
    coin_text = (
        _format_trade_order_coin_filled_size_with_fallback(item, instruments)
        if filled
        else _format_trade_order_coin_size_with_fallback(item, instruments)
    )
    return _format_coin_then_contract_size(
        coin_text,
        getattr(item, "filled_size" if filled else "size", None),
        getattr(item, "inst_type", ""),
    )


def _format_coin_then_contract_size(coin_text: str, raw_size: object, inst_type: object) -> str:
    """Use one quantity presentation across orders, fills, and position history."""
    size_text = _format_trade_order_size(raw_size)
    if coin_text in {"-", "", size_text}:
        return coin_text if coin_text not in {"", "-"} else size_text
    normalized_type = str(inst_type or "").strip().upper()
    if normalized_type in {"SWAP", "FUTURES", "OPTION"}:
        # Historical fallbacks may already be expressed as 张 when metadata is
        # unavailable.  Do not produce the misleading "张（张）" duplicate.
        if coin_text.endswith(" 张"):
            return coin_text
        return f"{coin_text}（{size_text} 张）"
    return coin_text


def _format_fill_history_size_with_contracts(item: object, instruments: dict[str, object]) -> str:
    return _format_coin_then_contract_size(
        _format_fill_history_size_with_fallback(item, instruments),
        getattr(item, "fill_size", None),
        getattr(item, "inst_type", ""),
    )
POSITION_KLINE_BAR_MS = {
    "15m": 15 * 60 * 1000,
    "1H": 60 * 60 * 1000,
    "4H": 4 * 60 * 60 * 1000,
    "1D": 24 * 60 * 60 * 1000,
}


def _position_kline_timestamp(*values: object) -> int | None:
    for value in values:
        try:
            timestamp = int(str(value or "").strip())
        except (TypeError, ValueError):
            continue
        if timestamp <= 0:
            continue
        return timestamp * 1000 if timestamp < 100_000_000_000 else timestamp
    return None


def _position_kline_positive_decimal(value: object) -> Decimal | None:
    try:
        parsed = Decimal(str(value or "").strip())
    except Exception:
        return None
    return parsed if parsed > 0 else None


def _position_history_kline_direction(item: OkxPositionHistoryItem) -> str | None:
    for value in (getattr(item, "pos_side", None), getattr(item, "direction", None)):
        direction = str(value or "").strip().lower()
        if direction in {"long", "short"}:
            return direction
    return None


def _position_history_kline_size(item: OkxPositionHistoryItem, *keys: str) -> Decimal | None:
    raw = item.raw if isinstance(item.raw, dict) else {}
    for key in keys:
        value = _position_kline_positive_decimal(raw.get(key))
        if value is not None:
            return value
    return _position_kline_positive_decimal(getattr(item, "close_size", None))


_POSITION_KLINE_USD_LIKE_CURRENCIES = frozenset({"USD", "USDT", "USDC"})


def _position_kline_base_quantity(
    quantity: Decimal | None,
    *,
    instrument: Instrument | None,
    base_currency: str,
    reference_price: Decimal | None,
) -> Decimal | None:
    """Convert OKX contract count to underlying quantity for chart labels."""
    if quantity is None:
        return None
    if instrument is None or str(instrument.inst_type or "").strip().upper() == "SPOT":
        return quantity
    if instrument.ct_val is None or instrument.ct_val <= 0:
        return None
    multiplier = instrument.ct_mult if instrument.ct_mult is not None and instrument.ct_mult > 0 else Decimal("1")
    contract_value = instrument.ct_val * multiplier
    if contract_value <= 0:
        return None
    value_currency = str(instrument.ct_val_ccy or base_currency).strip().upper()
    if value_currency == base_currency:
        return quantity * contract_value
    if value_currency in _POSITION_KLINE_USD_LIKE_CURRENCIES and reference_price is not None and reference_price > 0:
        return quantity * contract_value / reference_price
    return None


def _position_history_kline_price_markers(
    item: OkxPositionHistoryItem,
    *,
    usdt_prices: dict[str, Decimal] | None = None,
    instrument: Instrument | None = None,
) -> tuple[PositionPriceMarker, ...]:
    raw = item.raw if isinstance(item.raw, dict) else {}
    direction = _position_history_kline_direction(item)
    if direction is None:
        return ()
    opened_at = _position_kline_timestamp(raw.get("openTime"), raw.get("openTs"), raw.get("cTime"), raw.get("createdTime"))
    closed_at = _position_kline_timestamp(raw.get("closeTime"), raw.get("closeTs"), raw.get("uTime"), raw.get("updateTime"), item.update_time)
    markers: list[PositionPriceMarker] = []
    open_price = _position_kline_positive_decimal(getattr(item, "open_avg_price", None))
    close_price = _position_kline_positive_decimal(getattr(item, "close_avg_price", None))
    open_size = _position_history_kline_size(item, "openMaxPos", "maxPos", "openPos")
    close_size = _position_history_kline_size(item, "closeTotalPos", "closePos", "closeSz")
    base_currency = str(getattr(item, "inst_id", "") or "").strip().upper().split("-", 1)[0]
    usdt_rate = None
    if usdt_prices:
        candidate = usdt_prices.get(base_currency)
        if isinstance(candidate, Decimal) and candidate > 0:
            usdt_rate = candidate
    quantity_base = _position_kline_base_quantity(
        open_size,
        instrument=instrument,
        base_currency=base_currency,
        reference_price=usdt_rate,
    )
    close_quantity_base = _position_kline_base_quantity(
        close_size,
        instrument=instrument,
        base_currency=base_currency,
        reference_price=usdt_rate,
    )
    realized_pnl = getattr(item, "realized_pnl", None)
    pnl_currency = ""
    realized_pnl_usdt: Decimal | None = None
    if isinstance(realized_pnl, Decimal):
        pnl_currency = _infer_position_history_pnl_currency(item)
        if usdt_prices:
            realized_pnl_usdt = _position_history_realized_pnl_usdt(item, usdt_prices)
    if opened_at is not None and open_price is not None:
        entry = PositionPriceMarker(
            "entry",
            opened_at,
            open_price,
            direction,
            quantity=open_size,
            quantity_unit=base_currency if quantity_base is not None else "张",
            quantity_base=quantity_base,
        )
        if entry.quantity_base is not None and usdt_rate is not None:
            entry = replace(
                entry,
                entry_value_usdt=entry.price * entry.quantity_base * usdt_rate,
            )
        markers.append(entry)
    if closed_at is not None and close_price is not None:
        exit_marker = PositionPriceMarker(
            "exit",
            closed_at,
            close_price,
            direction,
            realized_pnl=realized_pnl if isinstance(realized_pnl, Decimal) else None,
            pnl_currency=pnl_currency,
            realized_pnl_usdt=realized_pnl_usdt,
            quantity=close_size,
            quantity_unit=base_currency if close_quantity_base is not None else "张",
            quantity_base=close_quantity_base,
        )
        if exit_marker.quantity_base is not None and usdt_rate is not None:
            exit_marker = replace(
                exit_marker,
                exit_value_usdt=exit_marker.price * exit_marker.quantity_base * usdt_rate,
            )
        markers.append(exit_marker)
    return tuple(markers)


def _current_position_kline_price_markers(
    position: OkxPosition,
    *,
    usdt_prices: dict[str, Decimal] | None = None,
    instrument: Instrument | None = None,
) -> tuple[PositionPriceMarker, ...]:
    raw = position.raw if isinstance(position.raw, dict) else {}
    opened_at = _position_kline_timestamp(
        raw.get("openTime"),
        raw.get("openTs"),
        raw.get("cTime"),
        raw.get("createdTime"),
    )
    price = _position_kline_positive_decimal(getattr(position, "avg_price", None))
    if opened_at is None or price is None:
        return ()
    direction = "short" if _position_is_short(position) else "long"
    quantity = _position_kline_positive_decimal(getattr(position, "position", None))
    if quantity is None:
        for key in ("pos", "availPos", "sz", "openPos"):
            quantity = _position_kline_positive_decimal(raw.get(key))
            if quantity is not None:
                break
    base_currency = str(getattr(position, "inst_id", "") or "").strip().upper().split("-", 1)[0]
    usdt_rate = usdt_prices.get(base_currency) if usdt_prices else None
    quantity_base = _position_kline_base_quantity(
        quantity,
        instrument=instrument,
        base_currency=base_currency,
        reference_price=usdt_rate if isinstance(usdt_rate, Decimal) and usdt_rate > 0 else None,
    )
    entry_value_usdt = None
    if quantity_base is not None and isinstance(usdt_rate, Decimal) and usdt_rate > 0:
        entry_value_usdt = price * quantity_base * usdt_rate
    return (
        PositionPriceMarker(
            "entry",
            opened_at,
            price,
            direction,
            quantity=quantity,
            quantity_unit=base_currency if quantity_base is not None else "张",
            quantity_base=quantity_base,
            entry_value_usdt=entry_value_usdt,
        ),
    )


def _position_history_kline_time_markers(item: OkxPositionHistoryItem) -> tuple[tuple[str, int], ...]:
    raw = item.raw if isinstance(item.raw, dict) else {}

    opened_at = _position_kline_timestamp(raw.get("openTime"), raw.get("openTs"), raw.get("cTime"), raw.get("createdTime"))
    closed_at = _position_kline_timestamp(raw.get("closeTime"), raw.get("closeTs"), raw.get("uTime"), raw.get("updateTime"), item.update_time)
    direction = _position_history_kline_direction(item) or ""
    markers: list[tuple[str, int]] = []
    if opened_at is not None:
        marker = PositionPriceMarker("entry", opened_at, Decimal("1"), direction)
        markers.append((position_marker_action_label(marker), opened_at))
    if closed_at is not None:
        marker = PositionPriceMarker("exit", closed_at, Decimal("1"), direction)
        markers.append((position_marker_action_label(marker), closed_at))
    return tuple(markers)


def _position_history_open_time_text(item: OkxPositionHistoryItem) -> str:
    raw = item.raw if isinstance(item.raw, dict) else {}
    opened_at = _position_kline_timestamp(
        raw.get("openTime"),
        raw.get("openTs"),
        raw.get("cTime"),
        raw.get("createdTime"),
    )
    return _format_okx_ms_timestamp(opened_at)


def _position_history_holding_hours(item: OkxPositionHistoryItem) -> int | None:
    """Format the time held through the latest close snapshot.

    ``update_time`` is the exchange/history snapshot time.  For a partial
    close it is the partial-close time; when the position is fully closed the
    later full-close snapshot replaces it, so the displayed duration follows
    the position lifecycle naturally.
    """
    raw = item.raw if isinstance(item.raw, dict) else {}
    opened_at = _position_kline_timestamp(
        raw.get("openTime"),
        raw.get("openTs"),
        raw.get("cTime"),
        raw.get("createdTime"),
    )
    closed_at = _position_kline_timestamp(
        raw.get("closeTime"),
        raw.get("closeTs"),
        raw.get("uTime"),
        raw.get("updateTime"),
        item.update_time,
    )
    if opened_at is None or closed_at is None or closed_at < opened_at:
        return None
    total_seconds = (closed_at - opened_at) // 1000
    return total_seconds // 3600


def _position_history_holding_time_text(item: OkxPositionHistoryItem) -> str:
    total_hours = _position_history_holding_hours(item)
    if total_hours is None:
        return "-"
    days, hours = divmod(total_hours, 24)
    return f"{days}天{hours}小时" if days else f"{hours}小时"


def _position_history_pnl_sort_value(
    item: OkxPositionHistoryItem,
    usdt_prices: dict[str, Decimal],
) -> Decimal | None:
    """Return the economic P&L value used by the history table sorter."""
    converted = _position_history_realized_pnl_usdt(item, usdt_prices)
    return converted if converted is not None else item.realized_pnl


def _position_history_raw_size_text(
    item: OkxPositionHistoryItem,
    instruments: dict[str, object],
    *keys: str,
) -> str:
    raw = item.raw if isinstance(item.raw, dict) else {}
    for key in keys:
        try:
            value = Decimal(str(raw.get(key) or "").strip())
        except Exception:
            continue
        if value >= 0:
            coin_text = _format_position_history_size_with_fallback(replace(item, close_size=value), instruments)
            return _format_coin_then_contract_size(coin_text, value, item.inst_type)
    return "-"


def _position_history_status_text(item: OkxPositionHistoryItem) -> str:
    raw = item.raw if isinstance(item.raw, dict) else {}
    explicit = str(raw.get("posStatus") or raw.get("positionStatus") or "").strip().lower()
    if explicit in {"partial", "partial_close", "partially_closed", "部分平仓"}:
        return "部分平仓"
    if explicit in {"full", "full_close", "closed", "全部平仓"}:
        return "全部平仓"
    try:
        max_size = Decimal(str(raw.get("openMaxPos") or raw.get("maxPos") or "").strip())
        closed_size = Decimal(
            str(raw.get("closeTotalPos") or raw.get("closePos") or raw.get("closeSz") or item.close_size or "").strip()
        )
    except Exception:
        return "全部平仓"
    return "部分平仓" if max_size > 0 and closed_size < max_size else "全部平仓"


def _current_position_kline_time_markers(
    position: OkxPosition,
    history_items: list[OkxPositionHistoryItem],
) -> tuple[tuple[str, int], ...]:
    inst_id = str(getattr(position, "inst_id", "") or "").strip().upper()
    if not inst_id:
        return ()
    raw = position.raw if isinstance(position.raw, dict) else {}
    markers: list[tuple[str, int]] = []
    history_markers = [
        marker
        for item in history_items
        if str(item.inst_id or "").strip().upper() == inst_id
        for marker in _position_history_kline_time_markers(item)
    ]
    opened_at = _position_kline_timestamp(
        raw.get("openTime"),
        raw.get("openTs"),
        raw.get("cTime"),
        raw.get("createdTime"),
    )
    if opened_at is not None:
        direction = "short" if _position_is_short(position) else "long"
        marker = PositionPriceMarker("entry", opened_at, Decimal("1"), direction)
        entry_marker = (position_marker_action_label(marker), opened_at)
        if not any(timestamp == opened_at for _label, timestamp in history_markers):
            markers.append(entry_marker)
    markers.extend(history_markers)
    seen: set[tuple[str, int]] = set()
    unique_markers: list[tuple[str, int]] = []
    for marker in markers:
        if marker in seen:
            continue
        seen.add(marker)
        unique_markers.append(marker)
    return tuple(unique_markers)


def _position_kline_candle_limit(
    bar: str,
    time_markers: tuple[tuple[str, int], ...],
    *,
    now_ms: int | None = None,
) -> int:
    base_limit = 480
    bar_ms = POSITION_KLINE_BAR_MS.get(bar)
    timestamps = [timestamp for _label, timestamp in time_markers if timestamp > 0]
    if bar_ms is None or not timestamps:
        return base_limit
    current_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    oldest_timestamp = min(timestamps)
    if oldest_timestamp >= current_ms:
        return base_limit
    required_bars = ((current_ms - oldest_timestamp) + bar_ms - 1) // bar_ms
    return min(max(base_limit, required_bars + 32), 2000)


class NoteEditorDialog(QDialog):
    def __init__(self, *, title: str, prompt: str, initial_value: str, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        apply_qt_window_icon(self)
        self._result_text: str | None = None
        self.setWindowTitle(title)
        self.resize(520, 320)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(16, 16, 16, 16)
        layout.setSpacing(10)
        layout.addWidget(QLabel(prompt))

        self._editor = QTextEdit()
        self._editor.setPlainText(initial_value)
        layout.addWidget(self._editor, 1)

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self._accept)
        buttons.rejected.connect(self.reject)
        buttons.button(QDialogButtonBox.StandardButton.Ok).setText("保存")
        buttons.button(QDialogButtonBox.StandardButton.Cancel).setText("取消")
        layout.addWidget(buttons)

    @property
    def result_text(self) -> str | None:
        return self._result_text

    def _accept(self) -> None:
        self._result_text = _normalize_position_note_text(self._editor.toPlainText())
        self.accept()


class QuantityInputDialog(QDialog):
    def __init__(
        self,
        *,
        title: str,
        prompt: str,
        initial_value: str,
        unit_text: str,
        parent: QWidget | None = None,
    ) -> None:
        super().__init__(parent)
        apply_qt_window_icon(self)
        self._result_text: str | None = None
        self.setWindowTitle(title)
        self.resize(460, 170)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(16, 16, 16, 16)
        layout.setSpacing(10)

        prompt_label = QLabel(prompt)
        prompt_label.setWordWrap(True)
        prompt_font = QFont(self.font())
        prompt_font.setPointSize(max(prompt_font.pointSize(), 12))
        prompt_label.setFont(prompt_font)
        layout.addWidget(prompt_label)

        row = QHBoxLayout()
        row.setSpacing(8)
        self._edit = QLineEdit(initial_value)
        edit_font = QFont(self.font())
        edit_font.setPointSize(max(edit_font.pointSize() + 4, 16))
        edit_font.setBold(True)
        self._edit.setFont(edit_font)
        self._edit.setMinimumHeight(38)
        self._edit.setStyleSheet(
            "QLineEdit { color: #0f172a; padding: 4px 8px; selection-color: #ffffff; selection-background-color: #2563eb; }"
            "QLineEdit:focus { border: 2px solid #2563eb; }"
        )
        edit_palette = self._edit.palette()
        edit_palette.setColor(QPalette.ColorRole.Text, QColor("#0f172a"))
        edit_palette.setColor(QPalette.ColorRole.Highlight, QColor("#2563eb"))
        edit_palette.setColor(QPalette.ColorRole.HighlightedText, QColor("#ffffff"))
        self._edit.setPalette(edit_palette)
        self._edit.selectAll()
        row.addWidget(self._edit, 1)
        unit_label = QLabel(unit_text)
        unit_label.setObjectName("Subtle")
        unit_label.setFont(prompt_font)
        row.addWidget(unit_label)
        layout.addLayout(row)

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self._accept)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)

    @property
    def result_text(self) -> str | None:
        return self._result_text

    def _accept(self) -> None:
        self._result_text = self._edit.text().strip()
        self.accept()


class AccountOverviewDialog(QDialog):
    def __init__(self, *, summary_text: str, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        apply_qt_window_icon(self)
        self.setWindowTitle("账户信息")
        self.resize(920, 680)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(16, 16, 16, 16)
        layout.setSpacing(12)
        title = QLabel("账户持仓概览")
        title.setObjectName("SectionTitle")
        layout.addWidget(title)

        detail = QTextEdit()
        detail.setReadOnly(True)
        detail_font = QFont("Consolas")
        detail_font.setPointSize(10)
        detail.setFont(detail_font)
        detail.setPlainText(summary_text)
        layout.addWidget(detail, 1)

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Close)
        buttons.rejected.connect(self.reject)
        buttons.button(QDialogButtonBox.StandardButton.Close).setText("关闭")
        layout.addWidget(buttons)


class InstrumentKlineLoadThread(QThread):
    loaded = Signal(str, str, str, str, object)
    failed = Signal(str, str, str, str)

    def __init__(self, *, inst_id: str, inst_type: str, bar: str, limit: int = 240, before_ts: int | None = None) -> None:
        super().__init__()
        self._inst_id = inst_id.strip().upper()
        self._inst_type = inst_type.strip().upper()
        self._bar = bar.strip()
        self._limit = max(60, limit)
        self._before_ts = before_ts if before_ts is not None and before_ts > 0 else None

    def run(self) -> None:
        source = "mark" if self._inst_type == "OPTION" else "trade"
        try:
            if source == "mark":
                cache_key = _position_mark_candle_cache_key(self._inst_id)
                cached = load_candle_cache(cache_key, self._bar, limit=None)
                expired = _is_expired_option_inst_id(self._inst_id)
                if expired:
                    if self._before_ts is not None:
                        candles = [item for item in cached if item.ts < self._before_ts][-self._limit :]
                    else:
                        candles = cached[-self._limit :]
                    cache_source = "mark_cache"
                    if not candles:
                        # Older versions of the app may have saved option trade
                        # candles under the plain instrument id. Use them only as
                        # a clearly labeled fallback; never present them as marks.
                        trade_cached = load_candle_cache(self._inst_id, self._bar, limit=None)
                        if self._before_ts is not None:
                            candles = [item for item in trade_cached if item.ts < self._before_ts][-self._limit :]
                        else:
                            candles = trade_cached[-self._limit :]
                        cache_source = "trade_cache"
                    if not candles:
                        raise ValueError(f"已到期合约没有本地 {self._bar} K 线缓存。")
                    self.loaded.emit(self._inst_id, self._inst_type, self._bar, cache_source, candles)
                    return

            client = OkxRestClient()
            if source == "mark":
                candles = (
                    client.get_mark_price_candles_before(self._inst_id, self._bar, self._before_ts, limit=self._limit)
                    if self._before_ts is not None
                    else client.get_mark_price_candles(self._inst_id, self._bar, limit=self._limit)
                )
            else:
                candles = (
                    client.get_candles_history_before(self._inst_id, self._bar, self._before_ts, limit=self._limit)
                    if self._before_ts is not None
                    else client.get_candles_history(self._inst_id, self._bar, limit=self._limit)
                )
            if not candles:
                if self._before_ts is not None:
                    self.loaded.emit(self._inst_id, self._inst_type, self._bar, source, [])
                    return
                raise ValueError("当前周期没有可用 K 线数据。")
            if source == "mark":
                save_candle_cache(
                    _position_mark_candle_cache_key(self._inst_id),
                    self._bar,
                    merge_candles(cached, candles),
                    max_records=max(12_000, len(cached), len(candles)),
                )
            self.loaded.emit(self._inst_id, self._inst_type, self._bar, source, candles)
        except Exception as exc:  # noqa: BLE001
            self.failed.emit(self._inst_id, self._inst_type, self._bar, str(exc))


class InstrumentKlineDialog(QDialog):
    def __init__(
        self,
        *,
        initial_bar: str = "1H",
        initial_width: int = 1280,
        initial_height: int = 760,
        prefs_changed: Callable[[str, int, int], None] | None = None,
        linked_requested: Callable[[str], None] | None = None,
        parent: QWidget | None = None,
    ) -> None:
        super().__init__(parent)
        apply_qt_window_icon(self)
        self.setWindowTitle("合约 K 线图")
        requested_width = max(int(initial_width), 480)
        requested_height = max(int(initial_height), 320)
        screen = QApplication.primaryScreen()
        if screen is not None:
            available = screen.availableGeometry()
            requested_width = min(requested_width, max(480, available.width() - 24))
            requested_height = min(requested_height, max(320, available.height() - 48))
        self.resize(requested_width, requested_height)

        self._inst_id = ""
        self._inst_type = ""
        self._expired_option = False
        self._underlying_usdt_price: Decimal | None = None
        self._underlying_usdt_basis = ""
        self._option_entry_price: Decimal | None = None
        self._time_markers: tuple[tuple[str, int], ...] = ()
        self._position_price_markers: tuple[PositionPriceMarker, ...] = ()
        self._current_bar = initial_bar if initial_bar in {bar for _text, bar in POSITION_KLINE_BAR_OPTIONS} else "1H"
        self._load_thread: InstrumentKlineLoadThread | None = None
        self._loading_older_candles = False
        self._no_more_older_candles = False
        self._bar_buttons: dict[str, QPushButton] = {}
        self._prefs_changed = prefs_changed
        self._linked_requested = linked_requested
        self._auto_refresh_timer = QTimer(self)
        self._auto_refresh_timer.timeout.connect(self._load_current_bar)
        self._ema21_ema55_enabled = False

        layout = QVBoxLayout(self)
        layout.setContentsMargins(12, 12, 12, 12)
        layout.setSpacing(10)

        header = QVBoxLayout()
        header.setSpacing(8)
        self._title_label = QLabel("等待选择持仓")
        self._title_label.setObjectName("SectionTitle")
        self._title_label.setWordWrap(True)
        self._status_label = QLabel("点击持仓后自动加载对应 K 线。")
        self._status_label.setObjectName("Subtle")
        self._status_label.setWordWrap(True)
        header.addWidget(self._title_label)
        header.addWidget(self._status_label)
        layout.addLayout(header)

        bar_row = QHBoxLayout()
        bar_row.setSpacing(8)
        period_label = QLabel("周期")
        period_label.setMinimumWidth(40)
        bar_row.addWidget(period_label)
        for text, bar in POSITION_KLINE_BAR_OPTIONS:
            button = QPushButton(text)
            button.setCheckable(True)
            button.clicked.connect(lambda _checked=False, target_bar=bar: self._select_bar(target_bar))
            self._bar_buttons[bar] = button
            bar_row.addWidget(button)
        self._linked_button = QPushButton("切换联动 K 线")
        self._linked_button.setToolTip("切换到左侧期权、标底 DVOL、右侧期权联动 K 线")
        self._linked_button.clicked.connect(self._request_linked_kline)
        self._linked_button.setVisible(False)
        bar_row.addWidget(self._linked_button)
        self._moving_average_button = QPushButton("均线: EMA15/SMA50")
        self._moving_average_button.setCheckable(True)
        self._moving_average_button.setToolTip("切换持仓 K 线显示 EMA15/SMA50 或 EMA21/EMA55。")
        self._moving_average_button.toggled.connect(self._toggle_moving_average_mode)
        bar_row.addWidget(self._moving_average_button)
        self._auto_refresh_button = QPushButton("自动刷新:开")
        self._auto_refresh_button.setCheckable(True)
        self._auto_refresh_button.setChecked(True)
        self._auto_refresh_button.toggled.connect(self._toggle_auto_refresh)
        bar_row.addWidget(self._auto_refresh_button)
        screenshot_button = QPushButton("截图到剪贴板")
        screenshot_button.clicked.connect(self._copy_chart_screenshot_to_clipboard)
        bar_row.addWidget(screenshot_button)
        bar_row.addStretch(1)
        layout.addLayout(bar_row)

        self._chart = CandlestickChartView()
        # Use a small relay lambda here.  PySide can fail to resolve a dynamically
        # imported decorated slot on this dialog's meta-object at runtime.
        self._chart.older_data_requested.connect(lambda before_ts: self._load_older_candles(int(before_ts)))
        self._chart.show_message("请点击一条持仓加载 K 线")
        layout.addWidget(self._chart, 1)
        self._sync_bar_buttons()

    def show_instrument(
        self,
        *,
        inst_id: str,
        inst_type: str,
        underlying_usdt_price: Decimal | None = None,
        underlying_usdt_basis: str = "",
        option_entry_price: Decimal | None = None,
        time_markers: tuple[tuple[str, int], ...] = (),
        position_price_markers: tuple[PositionPriceMarker, ...] = (),
    ) -> None:
        self._inst_id = inst_id.strip().upper()
        self._inst_type = inst_type.strip().upper()
        self._expired_option = self._inst_type == "OPTION" and _is_expired_option_inst_id(self._inst_id)
        self._linked_button.setVisible(self._inst_type == "OPTION" and self._linked_requested is not None)
        self._underlying_usdt_price = underlying_usdt_price if underlying_usdt_price is not None and underlying_usdt_price > 0 else None
        self._underlying_usdt_basis = underlying_usdt_basis.strip() if self._underlying_usdt_price is not None else ""
        self._option_entry_price = option_entry_price if option_entry_price is not None and option_entry_price > 0 else None
        self._time_markers = tuple(time_markers)
        self._position_price_markers = tuple(position_price_markers)
        self._no_more_older_candles = False
        self._update_title()
        self._load_current_bar()
        self._sync_auto_refresh_timer()
        self.show()
        self.raise_()
        self.activateWindow()

    @Slot()
    def _request_linked_kline(self) -> None:
        if self._inst_type != "OPTION" or not self._inst_id or self._linked_requested is None:
            return
        self._linked_requested(self._inst_id)

    @staticmethod
    def _auto_refresh_interval_ms(bar: str) -> int:
        return {
            "15m": 45_000,
            "1H": 60_000,
            "4H": 3 * 60_000,
            "1D": 10 * 60_000,
        }.get(bar, 60_000)

    def _sync_auto_refresh_timer(self) -> None:
        self._auto_refresh_timer.setInterval(self._auto_refresh_interval_ms(self._current_bar))
        if self._auto_refresh_button.isChecked() and self._inst_id:
            self._auto_refresh_timer.start()
        else:
            self._auto_refresh_timer.stop()

    @Slot(bool)
    def _toggle_auto_refresh(self, enabled: bool) -> None:
        self._auto_refresh_button.setText("自动刷新:开" if enabled else "自动刷新:关")
        self._sync_auto_refresh_timer()
        if enabled and self._inst_id:
            self._load_current_bar()

    @Slot(bool)
    def _toggle_moving_average_mode(self, enabled: bool) -> None:
        self._ema21_ema55_enabled = enabled
        self._moving_average_button.setText("均线: EMA21/EMA55" if enabled else "均线: EMA15/SMA50")
        self._chart.set_moving_average_mode("ema21_ema55" if enabled else "ema15_sma50")

    @Slot()
    def _copy_chart_screenshot_to_clipboard(self) -> None:
        if not self._chart.isVisible():
            self._status_label.setText("当前没有可截图的 K 线区域。")
            return
        screenshot = self._chart.grab()
        if screenshot.isNull():
            self._status_label.setText("K 线截图失败，请稍后重试。")
            return
        clipboard = QApplication.clipboard()
        if clipboard is None:
            self._status_label.setText("系统剪贴板不可用，无法复制截图。")
            return
        clipboard.setPixmap(screenshot)
        self._status_label.setText("当前 K 线图表已复制到剪贴板。")

    def closeEvent(self, event) -> None:  # noqa: ANN001
        self._auto_refresh_timer.stop()
        if self._load_thread is not None and self._load_thread.isRunning():
            self._load_thread.requestInterruption()
            self._load_thread.wait(1500)
        self._emit_prefs_changed()
        super().closeEvent(event)

    def resizeEvent(self, event) -> None:  # noqa: ANN001
        super().resizeEvent(event)
        self._emit_prefs_changed()

    def _select_bar(self, bar: str) -> None:
        self._current_bar = bar
        self._sync_bar_buttons()
        self._sync_auto_refresh_timer()
        self._emit_prefs_changed()
        self._load_current_bar()

    def _sync_bar_buttons(self) -> None:
        for bar, button in self._bar_buttons.items():
            checked = bar == self._current_bar
            button.blockSignals(True)
            button.setChecked(checked)
            button.blockSignals(False)
            button.setObjectName("Primary" if checked else "")
            button.style().unpolish(button)
            button.style().polish(button)

    def _update_title(self) -> None:
        if not self._inst_id:
            self._title_label.setText("等待选择持仓")
            return
        source_label = "标记价格K线" if self._inst_type == "OPTION" else "成交价格K线"
        expiry_label = " | 已到期合约" if self._expired_option else ""
        self._title_label.setText(f"{self._inst_id} | {source_label}{expiry_label}")

    @Slot()
    def _load_current_bar(self) -> None:
        if not self._inst_id:
            return
        if self._load_thread is not None and self._load_thread.isRunning():
            return
        source_label = "标记价格" if self._inst_type == "OPTION" else "成交价格"
        loading_source = "本地缓存" if self._expired_option else source_label
        self._status_label.setText(f"正在加载 {self._inst_id} {self._current_bar} {loading_source} K 线...")
        self._load_thread = InstrumentKlineLoadThread(
            inst_id=self._inst_id,
            inst_type=self._inst_type,
            bar=self._current_bar,
            limit=_position_kline_candle_limit(self._current_bar, self._time_markers),
        )
        self._loading_older_candles = False
        self._load_thread.loaded.connect(self._apply_loaded_candles)
        self._load_thread.failed.connect(self._apply_load_error)
        self._load_thread.finished.connect(self._clear_finished_thread)
        self._load_thread.start()

    def _load_older_candles(self, before_ts: int) -> None:
        if not self._inst_id or self._no_more_older_candles:
            return
        if self._load_thread is not None and self._load_thread.isRunning():
            return
        if before_ts <= 0:
            return
        self._loading_older_candles = True
        self._status_label.setText(f"正在加载 {self._inst_id} 更早的 K 线...")
        self._load_thread = InstrumentKlineLoadThread(
            inst_id=self._inst_id,
            inst_type=self._inst_type,
            bar=self._current_bar,
            limit=240,
            before_ts=before_ts,
        )
        self._load_thread.loaded.connect(self._apply_loaded_candles)
        self._load_thread.failed.connect(self._apply_load_error)
        self._load_thread.finished.connect(self._clear_finished_thread)
        self._load_thread.start()

    @Slot(str, str, str, str, object)
    def _apply_loaded_candles(
        self,
        inst_id: str,
        inst_type: str,
        bar: str,
        source: str,
        candles: object,
    ) -> None:
        if inst_id != self._inst_id or inst_type != self._inst_type or bar != self._current_bar:
            return
        if not isinstance(candles, list):
            return
        source_label = "标记价格" if source.startswith("mark") else "成交价格"
        if source == "trade_cache":
            self._title_label.setText(f"{inst_id} | 成交价格K线 | 已到期合约（本地缓存）")
        if self._loading_older_candles:
            self._loading_older_candles = False
            if not candles:
                self._no_more_older_candles = True
                self._status_label.setText(f"{inst_id} | 已加载到最早的 K 线数据")
                return
            loaded_more = self._chart.prepend_candles(candles)
            if not loaded_more:
                self._no_more_older_candles = True
                self._status_label.setText(f"{inst_id} | 已加载到最早的 K 线数据")
                return
            self._status_label.setText(f"{inst_id} | 已加载更多 K 线，可继续向左拖动")
            return
        else:
            self._chart.set_candles(
                title=f"{inst_id} {source_label}K线 | {bar}",
                candles=candles,
                show_moving_averages=True,
                moving_average_mode="ema21_ema55" if self._ema21_ema55_enabled else "ema15_sma50",
                tooltip_close_usdt_rate=self._underlying_usdt_price if inst_type == "OPTION" else None,
                tooltip_close_usdt_basis=self._underlying_usdt_basis if inst_type == "OPTION" else "",
                tooltip_entry_price=self._option_entry_price if inst_type == "OPTION" else None,
                time_markers=self._time_markers,
                position_price_markers=self._position_price_markers,
            )
        latest = candles[-1] if candles else None
        latest_text = ""
        latest_time_text = ""
        if isinstance(latest, Candle):
            latest_text = f" | 最新价 {latest.close}"
            latest_time_text = f" | 时间 {datetime.fromtimestamp(latest.ts / 1000).strftime('%Y-%m-%d %H:%M:%S')}"
        cache_text = " | 到期合约本地标记价缓存" if source == "mark_cache" else " | 到期合约本地成交价缓存" if source == "trade_cache" else ""
        self._status_label.setText(f"{inst_id} | {bar} | {source_label} K 线已加载{cache_text}{latest_text}{latest_time_text}")

    @Slot(str, str, str, str)
    def _apply_load_error(self, inst_id: str, inst_type: str, bar: str, message: str) -> None:
        if inst_id != self._inst_id or inst_type != self._inst_type or bar != self._current_bar:
            return
        if self._loading_older_candles:
            self._loading_older_candles = False
            self._status_label.setText(f"更早的 K 线加载失败：{message}；继续向左拖动可重试")
            return
        self._chart.show_message(f"{inst_id} K 线加载失败")
        self._status_label.setText(f"K 线加载失败：{message}")

    @Slot()
    def _clear_finished_thread(self) -> None:
        if self._load_thread is not None:
            self._load_thread.deleteLater()
            self._load_thread = None

    def _emit_prefs_changed(self) -> None:
        if self._prefs_changed is None:
            return
        try:
            self._prefs_changed(self._current_bar, self.width(), self.height())
        except Exception:
            return


class ColumnSettingsDialog(QDialog):
    def __init__(
        self,
        *,
        column_defs: tuple[tuple[str, str, int, Qt.AlignmentFlag], ...],
        visible_columns: set[str],
        toggle_callback,
        parent: QWidget | None = None,
    ) -> None:
        super().__init__(parent)
        apply_qt_window_icon(self)
        self.setWindowTitle("持仓大窗列设置")
        self.resize(560, 520)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(16, 16, 16, 16)
        layout.setSpacing(10)
        tip = QLabel("可按区域勾选显示/隐藏列。`合约 / 分组` 为结构列，当前固定显示。")
        tip.setObjectName("Subtle")
        tip.setWordWrap(True)
        layout.addWidget(tip)

        checks = QGridLayout()
        checks.setHorizontalSpacing(16)
        checks.setVerticalSpacing(8)
        for index, (column_id, heading, _width, _alignment) in enumerate(column_defs):
            checkbox = QCheckBox(heading)
            checkbox.setChecked(column_id in visible_columns)
            checkbox.stateChanged.connect(lambda _state, cid=column_id: toggle_callback(cid))
            checks.addWidget(checkbox, index // 2, index % 2)
        wrapper = QWidget()
        wrapper.setLayout(checks)
        layout.addWidget(wrapper, 1)

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Close)
        buttons.rejected.connect(self.reject)
        buttons.button(QDialogButtonBox.StandardButton.Close).setText("关闭")
        layout.addWidget(buttons)


class LegacyOptionToolsHost:
    def __init__(
        self,
        *,
        parent: QWidget,
        runtime_provider: Callable[[], object | None],
    ) -> None:
        self._parent = parent
        self._runtime_provider = runtime_provider

    def shutdown(self) -> None:
        return

    def open_option_roll(
        self,
        *,
        position: OkxPosition,
        instrument: object,
        ticker: object,
        api_name: str,
    ) -> None:
        project_root = Path(__file__).resolve().parents[1]
        command = [
            sys.executable,
            str(project_root / "main.py"),
            "--data-dir",
            str(data_root()),
            "--option-roll-inst-id",
            position.inst_id,
            "--option-roll-pos-side",
            position.pos_side,
            "--option-roll-size",
            str(position.position),
            "--option-roll-profile",
            api_name,
        ]
        subprocess.Popen(command, cwd=str(project_root))


class PositionProtectionDialog(QDialog):
    def __init__(
        self,
        *,
        manager: PositionProtectionManager,
        client: OkxRestClient,
        runtime_provider: Callable[[], object | None],
        selected_option_provider: Callable[[], OkxPosition | None],
        notifier_provider: Callable[[], EmailNotifier | None] | None = None,
        parent: QWidget | None = None,
    ) -> None:
        super().__init__(parent)
        apply_qt_window_icon(self)
        self._manager = manager
        self._client = client
        self._runtime_provider = runtime_provider
        self._selected_option_provider = selected_option_provider
        self._notifier_provider = notifier_provider
        self._selected_position: OkxPosition | None = None
        self._form_position_key = ""
        self._session_ids: list[str] = []
        self._last_fixed_price_memory = {"tp": "", "sl": ""}
        self._last_abnormal_protection_alert: dict[str, str] = {}

        self.setWindowTitle("设置期权保护")
        self.resize(1080, 760)

        self._build_ui()
        self._safe_refresh_from_selection(force=True, context="init")
        self._safe_refresh_sessions(context="init")

        self._refresh_timer = QTimer(self)
        self._refresh_timer.timeout.connect(self._on_refresh_timer_timeout)
        self._refresh_timer.start(1200)

    def _build_ui(self) -> None:
        layout = QVBoxLayout(self)
        layout.setContentsMargins(12, 12, 12, 12)
        layout.setSpacing(10)

        top_panel = QFrame()
        top_panel.setObjectName("Panel")
        top_layout = QVBoxLayout(top_panel)
        top_layout.setContentsMargins(12, 12, 12, 12)
        top_layout.setSpacing(10)

        self._title_label = QLabel("请先在当前持仓里选中一条期权仓位。")
        self._title_label.setObjectName("SectionTitle")
        self._title_label.setWordWrap(True)
        self._logic_hint = QLabel("保护逻辑会跟随上方选中的期权仓位。")
        self._logic_hint.setObjectName("Subtle")
        self._logic_hint.setWordWrap(True)
        top_layout.addWidget(self._title_label)
        top_layout.addWidget(self._logic_hint)

        form = QGridLayout()
        form.setHorizontalSpacing(10)
        form.setVerticalSpacing(10)

        self._trigger_combo = QComboBox()
        for label in PROTECTION_TRIGGER_SOURCE_OPTIONS:
            self._trigger_combo.addItem(label)
        self._trigger_combo.currentIndexChanged.connect(self._safe_handle_trigger_source_changed)

        self._spot_symbol_edit = QLineEdit()
        self._tp_trigger_edit = QLineEdit()
        self._sl_trigger_edit = QLineEdit()
        self._tp_mode_combo = QComboBox()
        self._sl_mode_combo = QComboBox()
        for label in PROTECTION_ORDER_MODE_OPTIONS:
            self._tp_mode_combo.addItem(label)
            self._sl_mode_combo.addItem(label)
        self._tp_mode_combo.currentIndexChanged.connect(self._safe_handle_order_mode_changed)
        self._sl_mode_combo.currentIndexChanged.connect(self._safe_handle_order_mode_changed)
        self._tp_price_edit = QLineEdit()
        self._sl_price_edit = QLineEdit()
        self._tp_slippage_edit = QLineEdit("0")
        self._sl_slippage_edit = QLineEdit("0")
        self._poll_seconds_edit = QLineEdit("2")

        form.addWidget(QLabel("触发条件"), 0, 0)
        form.addWidget(self._trigger_combo, 0, 1)
        form.addWidget(QLabel("现货标的"), 0, 2)
        form.addWidget(self._spot_symbol_edit, 0, 3)
        form.addWidget(QLabel("止盈触发价"), 1, 0)
        form.addWidget(self._tp_trigger_edit, 1, 1)
        form.addWidget(QLabel("止损触发价"), 1, 2)
        form.addWidget(self._sl_trigger_edit, 1, 3)
        form.addWidget(QLabel("止盈报单方式"), 2, 0)
        form.addWidget(self._tp_mode_combo, 2, 1)
        form.addWidget(QLabel("止盈报单价格"), 2, 2)
        form.addWidget(self._tp_price_edit, 2, 3)
        form.addWidget(QLabel("止盈滑点"), 3, 0)
        form.addWidget(self._tp_slippage_edit, 3, 1)
        form.addWidget(QLabel("轮询秒数"), 3, 2)
        form.addWidget(self._poll_seconds_edit, 3, 3)
        form.addWidget(QLabel("止损报单方式"), 4, 0)
        form.addWidget(self._sl_mode_combo, 4, 1)
        form.addWidget(QLabel("止损报单价格"), 4, 2)
        form.addWidget(self._sl_price_edit, 4, 3)
        form.addWidget(QLabel("止损滑点"), 5, 0)
        form.addWidget(self._sl_slippage_edit, 5, 1)
        top_layout.addLayout(form)

        action_row = QHBoxLayout()
        start_button = QPushButton("启动保护")
        start_button.clicked.connect(self._start_selected_position_protection)
        stop_button = QPushButton("停止选中任务")
        stop_button.clicked.connect(self._stop_selected_position_protection)
        clear_button = QPushButton("清除已结束")
        clear_button.clicked.connect(self._clear_finished_position_protections)
        close_button = QPushButton("关闭")
        close_button.clicked.connect(self.close)
        action_row.addWidget(start_button)
        action_row.addWidget(stop_button)
        action_row.addWidget(clear_button)
        action_row.addStretch(1)
        action_row.addWidget(close_button)
        top_layout.addLayout(action_row)
        layout.addWidget(top_panel)

        bottom_split = QSplitter(Qt.Orientation.Vertical)

        sessions_panel = QFrame()
        sessions_panel.setObjectName("Panel")
        sessions_layout = QVBoxLayout(sessions_panel)
        sessions_layout.setContentsMargins(10, 10, 10, 10)
        sessions_layout.setSpacing(8)
        self._session_status_label = QLabel("当前没有运行中的期权保护任务。")
        self._session_status_label.setObjectName("Subtle")
        sessions_layout.addWidget(self._session_status_label)
        session_headers = (
            "API",
            "环境",
            "期权合约",
            "触发条件",
            "触发标的",
            "价格类型",
            "方向",
            "持仓方向",
            "止盈触发",
            "止损触发",
            "报单方式",
            "轮询",
            "状态",
            "启动时间",
        )
        self._sessions_table = QTableWidget(0, len(session_headers))
        self._sessions_table.setHorizontalHeaderLabels(session_headers)
        self._sessions_table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self._sessions_table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        self._sessions_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self._sessions_table.verticalHeader().setVisible(False)
        self._configure_sessions_table_columns(len(session_headers))
        self._sessions_table.itemSelectionChanged.connect(self._safe_handle_selected_session_detail_changed)
        sessions_layout.addWidget(self._sessions_table, 1)
        bottom_split.addWidget(sessions_panel)

        detail_panel = QFrame()
        detail_panel.setObjectName("Panel")
        detail_layout = QVBoxLayout(detail_panel)
        detail_layout.setContentsMargins(10, 10, 10, 10)
        detail_layout.setSpacing(8)
        detail_title = QLabel("任务详情")
        detail_title.setObjectName("SectionTitle")
        self._detail_text = QTextEdit()
        self._detail_text.setReadOnly(True)
        detail_layout.addWidget(detail_title)
        detail_layout.addWidget(self._detail_text, 1)
        bottom_split.addWidget(detail_panel)
        bottom_split.setSizes([340, 240])
        layout.addWidget(bottom_split, 1)

    def _configure_sessions_table_columns(self, column_count: int) -> None:
        header = self._sessions_table.horizontalHeader()
        header.setStretchLastSection(False)
        for column in range(column_count):
            header.setSectionResizeMode(column, QHeaderView.ResizeMode.ResizeToContents)
        for column in (2, 3, 4, 10, 13):
            header.setSectionResizeMode(column, QHeaderView.ResizeMode.Interactive)
        default_widths = {
            0: 120,
            1: 90,
            2: 210,
            3: 170,
            4: 120,
            10: 230,
            13: 96,
        }
        for column, width in default_widths.items():
            self._sessions_table.setColumnWidth(column, width)
        self._sessions_table.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAsNeeded)

    def _report_refresh_exception(self, context: str, exc: Exception) -> None:
        message = f"期权保护窗口刷新异常（{context}）：{exc}"
        append_log_line(f"[期权保护窗口] {message}")
        trace_text = traceback.format_exc().strip()
        if trace_text:
            for line in trace_text.splitlines():
                append_log_line(f"[期权保护窗口] {line}")
        if hasattr(self, "_session_status_label"):
            self._session_status_label.setText("期权保护窗口刷新异常，请重新打开后重试。")
        if hasattr(self, "_detail_text"):
            self._detail_text.setPlainText(message)

    def _safe_refresh_sessions(self, *, context: str) -> bool:
        try:
            self._refresh_sessions()
            return True
        except Exception as exc:
            self._report_refresh_exception(context, exc)
            return False

    def _safe_refresh_from_selection(self, *, force: bool, context: str) -> bool:
        try:
            self._refresh_from_selection(force=force)
            return True
        except Exception as exc:
            self._report_refresh_exception(context, exc)
            return False

    def _safe_refresh_selected_session_detail(self, *, context: str) -> bool:
        try:
            self._refresh_selected_session_detail()
            return True
        except Exception as exc:
            self._report_refresh_exception(context, exc)
            return False

    @Slot()
    def _safe_handle_selected_session_detail_changed(self) -> None:
        self._safe_refresh_selected_session_detail(context="selection")

    @Slot()
    def _safe_handle_trigger_source_changed(self) -> None:
        try:
            self._on_trigger_source_changed()
            if PROTECTION_TRIGGER_SOURCE_OPTIONS.get(self._trigger_combo.currentText(), "option_mark") == "spot_last":
                self._maybe_autofill_spot_trigger_prices()
        except Exception as exc:
            self._report_refresh_exception("trigger_source", exc)

    @Slot()
    def _safe_handle_order_mode_changed(self) -> None:
        try:
            self._refresh_order_mode_widgets()
        except Exception as exc:
            self._report_refresh_exception("order_mode", exc)

    @Slot()
    def _on_refresh_timer_timeout(self) -> None:
        self._safe_refresh_sessions(context="timer")
        self._safe_refresh_from_selection(force=False, context="timer")

    def closeEvent(self, event) -> None:  # type: ignore[override]
        self._refresh_timer.stop()
        super().closeEvent(event)

    def showEvent(self, event) -> None:  # type: ignore[override]
        if not self._refresh_timer.isActive():
            self._refresh_timer.start(1200)
        super().showEvent(event)

    def _current_position(self) -> OkxPosition | None:
        try:
            current = self._selected_option_provider()
        except Exception as exc:
            self._report_refresh_exception("selected_option_provider", exc)
            current = None
        if current is not None:
            self._selected_position = current
            return current
        return self._selected_position

    @staticmethod
    def _protection_position_size_text(position: OkxPosition) -> str:
        """Show option contracts together with their underlying-coin amount."""

        position_text = _format_optional_decimal(position.position)
        if str(position.inst_type or "").strip().upper() != "OPTION":
            return position_text
        contract_value, contract_currency = _position_contract_value_snapshot(position, None)
        if contract_value is None or contract_value <= 0 or not contract_currency:
            return f"{position_text}张"
        converted = abs(position.position) * contract_value
        return (
            f"{position_text}张（折合 {_format_optional_decimal(converted)} "
            f"{contract_currency.upper()}）"
        )

    def _refresh_from_selection(self, *, force: bool) -> None:
        position = self._current_position()
        if position is None and self._selected_position is None:
            self._title_label.setText("请先在当前持仓里选中一条期权仓位。")
            self._logic_hint.setText("保护逻辑会跟随上方选中的期权仓位。")
            return
        if position is None:
            return
        self._selected_position = position
        position_key = _position_tree_row_id(position)
        direction = derive_position_direction(position)
        self._title_label.setText(
            f"当前选中：{position.inst_id} | 方向={direction.upper()} | "
            f"持仓={self._protection_position_size_text(position)} | "
            f"开仓均价={_format_optional_decimal(position.avg_price)}"
        )
        if force or position_key != self._form_position_key:
            self._form_position_key = position_key
            self._trigger_combo.setCurrentIndex(0)
            self._spot_symbol_edit.setText(infer_default_spot_inst_id(position.inst_id))
            self._tp_trigger_edit.clear()
            self._sl_trigger_edit.clear()
            self._tp_mode_combo.setCurrentIndex(1 if self._tp_mode_combo.count() > 1 else 0)
            self._sl_mode_combo.setCurrentIndex(1 if self._sl_mode_combo.count() > 1 else 0)
            self._tp_price_edit.clear()
            self._sl_price_edit.clear()
            self._tp_slippage_edit.setText("0")
            self._sl_slippage_edit.setText("0")
            self._poll_seconds_edit.setText("2")
        self._on_trigger_source_changed()
        self._refresh_order_mode_widgets()

    def _on_trigger_source_changed(self) -> None:
        position = self._current_position()
        trigger_source = PROTECTION_TRIGGER_SOURCE_OPTIONS.get(self._trigger_combo.currentText(), "option_mark")
        self._spot_symbol_edit.setEnabled(trigger_source == "spot_last")
        if position is None:
            self._logic_hint.setText("保护逻辑会跟随上方选中的期权仓位。")
            return
        if trigger_source == "option_mark":
            trigger_inst_id = position.inst_id
            trigger_price_type = "mark"
        else:
            trigger_inst_id = normalize_spot_inst_id(self._spot_symbol_edit.text()) or infer_default_spot_inst_id(position.inst_id)
            trigger_price_type = "last"
        self._logic_hint.setText(
            describe_protection_price_logic(
                option_inst_id=position.inst_id,
                direction=derive_position_direction(position),
                trigger_inst_id=trigger_inst_id,
                trigger_price_type=trigger_price_type,
            )
        )

    def _maybe_autofill_spot_trigger_prices(self) -> None:
        tp_blank = not self._tp_trigger_edit.text().strip()
        sl_blank = not self._sl_trigger_edit.text().strip()
        if not tp_blank and not sl_blank:
            return
        position = self._current_position()
        if position is None:
            return
        trigger_inst_id = normalize_spot_inst_id(self._spot_symbol_edit.text()) or infer_default_spot_inst_id(position.inst_id)
        if not trigger_inst_id:
            return
        current_price = self._client.get_trigger_price(trigger_inst_id, "last")
        offset = Decimal("200")
        profit_on_rise = infer_protection_profit_on_rise(
            option_inst_id=position.inst_id,
            direction=derive_position_direction(position),
            trigger_inst_id=trigger_inst_id,
            trigger_price_type="last",
        )
        take_profit_price = current_price + offset if profit_on_rise else current_price - offset
        stop_loss_price = current_price - offset if profit_on_rise else current_price + offset
        if tp_blank:
            self._tp_trigger_edit.setText(format_decimal(take_profit_price))
        if sl_blank:
            self._sl_trigger_edit.setText(format_decimal(stop_loss_price))

    def _refresh_order_mode_widgets(self) -> None:
        self._sync_order_mode_widgets(mode_label=self._tp_mode_combo.currentText(), price_edit=self._tp_price_edit, slippage_edit=self._tp_slippage_edit, key="tp")
        self._sync_order_mode_widgets(mode_label=self._sl_mode_combo.currentText(), price_edit=self._sl_price_edit, slippage_edit=self._sl_slippage_edit, key="sl")

    def _sync_order_mode_widgets(self, *, mode_label: str, price_edit: QLineEdit, slippage_edit: QLineEdit, key: str) -> None:
        fixed_mode = _resolve_protection_order_mode_value(mode_label) == "fixed_price"
        if fixed_mode:
            if not price_edit.text().strip():
                price_edit.setText(self._last_fixed_price_memory.get(key, ""))
            price_edit.setEnabled(True)
            slippage_edit.setEnabled(False)
        else:
            current_text = price_edit.text().strip()
            if current_text:
                self._last_fixed_price_memory[key] = current_text
            price_edit.clear()
            price_edit.setEnabled(False)
            slippage_edit.setEnabled(True)

    def _start_selected_position_protection(self) -> None:
        runtime = self._runtime_provider()
        position = self._current_position()
        if runtime is None:
            QMessageBox.warning(self, "启动失败", "当前没有可用的 API 运行时。")
            return
        if position is None or position.inst_type != "OPTION":
            QMessageBox.information(self, "提示", "请先在当前持仓中选中一条期权仓位。")
            return
        try:
            protection = self._build_selected_position_protection(position)
            _validate_protection_live_price_availability(self._client, protection, position)
            self._manager.set_notifier(self._notifier_provider() if self._notifier_provider is not None else None)
            config = self._build_strategy_config(runtime=runtime, position=position, protection=protection)
            self._manager.start(runtime.credentials, config, protection)
            self._safe_refresh_sessions(context="start")
        except Exception as exc:
            QMessageBox.critical(self, "启动保护失败", str(exc))

    def _stop_selected_position_protection(self) -> None:
        session_id = self._selected_session_id()
        if not session_id:
            QMessageBox.information(self, "提示", "请先在下方任务列表里选中一条保护任务。")
            return
        try:
            self._manager.stop(session_id)
            self._refresh_sessions()
        except Exception as exc:
            QMessageBox.critical(self, "停止失败", str(exc))

    def _clear_finished_position_protections(self) -> None:
        cleared = self._manager.clear_finished()
        self._safe_refresh_sessions(context="clear_finished")
        if cleared <= 0:
            QMessageBox.information(self, "提示", "当前没有可清理的已结束任务。")

    def _build_selected_position_protection(self, position: OkxPosition) -> OptionProtectionConfig:
        trigger_source = PROTECTION_TRIGGER_SOURCE_OPTIONS[self._trigger_combo.currentText()]
        if trigger_source == "option_mark":
            trigger_inst_id = position.inst_id
            trigger_price_type = "mark"
            trigger_label = f"{position.inst_id} 标记价"
        else:
            trigger_inst_id = normalize_spot_inst_id(self._spot_symbol_edit.text())
            if not trigger_inst_id:
                raise ValueError("现货触发模式下，请填写现货标的，例如 BTC-USDT。")
            trigger_instrument = self._client.get_instrument(trigger_inst_id)
            if str(trigger_instrument.inst_type or "").upper() != "SPOT":
                raise ValueError("现货触发模式下，标的必须是现货交易对，例如 BTC-USDT。")
            trigger_price_type = "last"
            trigger_label = f"{trigger_inst_id} 最新价"

        take_profit_trigger = self._parse_optional_positive_decimal(self._tp_trigger_edit.text(), "止盈触发价")
        stop_loss_trigger = self._parse_optional_positive_decimal(self._sl_trigger_edit.text(), "止损触发价")
        if take_profit_trigger is None and stop_loss_trigger is None:
            raise ValueError("止盈触发价和止损触发价至少要填写一个。")

        position_raw = position.raw if isinstance(position.raw, dict) else {}
        position_id = str(position_raw.get("posId") or "").strip() or None
        position_created_at = str(position_raw.get("cTime") or "").strip() or None

        direction = derive_position_direction(position)
        _validate_protection_price_relationship(
            option_inst_id=position.inst_id,
            direction=direction,
            trigger_inst_id=trigger_inst_id,
            trigger_price_type=trigger_price_type,
            take_profit=take_profit_trigger,
            stop_loss=stop_loss_trigger,
        )

        take_profit_order_mode = PROTECTION_ORDER_MODE_OPTIONS[self._tp_mode_combo.currentText()]
        stop_loss_order_mode = PROTECTION_ORDER_MODE_OPTIONS[self._sl_mode_combo.currentText()]
        take_profit_order_price = self._parse_positive_decimal(self._tp_price_edit.text(), "止盈报单价格") if take_profit_order_mode == "fixed_price" else None
        stop_loss_order_price = self._parse_positive_decimal(self._sl_price_edit.text(), "止损报单价格") if stop_loss_order_mode == "fixed_price" else None
        return OptionProtectionConfig(
            option_inst_id=position.inst_id,
            trigger_inst_id=trigger_inst_id,
            trigger_price_type=trigger_price_type,
            direction=direction,
            pos_side=position.pos_side if position.pos_side and position.pos_side.lower() != "net" else None,
            take_profit_trigger=take_profit_trigger,
            stop_loss_trigger=stop_loss_trigger,
            take_profit_order_mode=take_profit_order_mode,
            take_profit_order_price=take_profit_order_price,
            take_profit_slippage=self._parse_nonnegative_decimal(self._tp_slippage_edit.text(), "止盈滑点"),
            stop_loss_order_mode=stop_loss_order_mode,
            stop_loss_order_price=stop_loss_order_price,
            stop_loss_slippage=self._parse_nonnegative_decimal(self._sl_slippage_edit.text(), "止损滑点"),
            poll_seconds=float(self._parse_positive_decimal(self._poll_seconds_edit.text(), "轮询秒数")),
            trigger_label=trigger_label,
            position_id=position_id,
            position_created_at=position_created_at,
        )

    def _build_strategy_config(self, *, runtime: object, position: OkxPosition, protection: OptionProtectionConfig) -> StrategyConfig:
        position_mode = "long_short" if position.pos_side and position.pos_side.lower() != "net" else "net"
        trade_mode = position.mgn_mode if position.mgn_mode in {"cross", "isolated"} else getattr(runtime, "trade_mode", "cross")
        return StrategyConfig(
            inst_id=protection.trigger_inst_id,
            bar="1H",
            ema_period=1,
            atr_period=1,
            atr_stop_multiplier=Decimal("1"),
            atr_take_multiplier=Decimal("1"),
            order_size=abs(position.position),
            trade_mode=trade_mode,
            signal_mode="long_only" if protection.direction == "long" else "short_only",
            position_mode=position_mode,
            environment=getattr(runtime, "environment", "live"),
            tp_sl_trigger_type=protection.trigger_price_type,
            strategy_id="manual_option_protection",
            poll_seconds=protection.poll_seconds,
            risk_amount=None,
            trade_inst_id=position.inst_id,
            tp_sl_mode="local_trade",
            local_tp_sl_inst_id=protection.trigger_inst_id,
            entry_side_mode="follow_signal",
            run_mode="trade",
        )

    def _selected_session_id(self) -> str:
        row = self._sessions_table.currentRow()
        if row < 0 or row >= len(self._session_ids):
            return ""
        return self._session_ids[row]

    def _refresh_sessions(self) -> None:
        sessions = self._manager.list_sessions()
        selected_before = self._selected_session_id()
        self._session_status_label.setText(f"当前保护任务：{len(sessions)}" if sessions else "当前没有运行中的期权保护任务。")
        self._sessions_table.setRowCount(len(sessions))
        self._session_ids = [item.session_id for item in sessions]
        for row, item in enumerate(sessions):
            order_mode_summary = (
                "止盈/止损: "
                f"{_format_protection_order_mode_label(item.take_profit_order_mode)}/"
                f"{_format_protection_order_mode_label(item.stop_loss_order_mode)}"
            )
            values = (
                item.api_name or "-",
                item.environment or "-",
                item.option_inst_id,
                item.trigger_label,
                item.trigger_inst_id,
                _format_protection_trigger_price_type(item.trigger_price_type),
                item.direction,
                item.pos_side or "-",
                _format_optional_decimal(item.take_profit_trigger),
                _format_optional_decimal(item.stop_loss_trigger),
                order_mode_summary,
                f"{item.poll_seconds:g}s",
                item.status,
                item.started_at.strftime("%H:%M:%S"),
            )
            for column, value in enumerate(values):
                cell = QTableWidgetItem(str(value))
                if column in {0, 1, 5, 6, 7, 8, 9, 11, 12, 13}:
                    cell.setTextAlignment(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter)
                self._sessions_table.setItem(row, column, cell)
        target_row = -1
        if selected_before and selected_before in self._session_ids:
            target_row = self._session_ids.index(selected_before)
        elif self._session_ids:
            target_row = 0
        if target_row >= 0:
            self._sessions_table.selectRow(target_row)
        else:
            self._detail_text.setPlainText("请选择一条保护任务查看详情。")
        self._refresh_selected_session_detail()

    def _refresh_selected_session_detail(self) -> None:
        session_id = self._selected_session_id()
        sessions = {item.session_id: item for item in self._manager.list_sessions()}
        session = sessions.get(session_id)
        if session is None:
            self._detail_text.setPlainText("请选择一条保护任务查看详情。")
            return

        status = str(session.status)
        last_message = (session.last_message or "").strip()
        detail_lines = [
            f"任务：{session.session_id}",
            f"API配置：{session.api_name or '-'}",
            f"运行环境：{session.environment or '-'}",
            f"期权合约：{session.option_inst_id}",
            f"触发条件：{session.trigger_label}",
            f"触发标的：{session.trigger_inst_id}",
            f"触发价格类型：{_format_protection_trigger_price_type(session.trigger_price_type)}",
            f"方向：{session.direction}",
            f"持仓方向：{session.pos_side or '-'}",
            f"止盈触发：{_format_optional_decimal(session.take_profit_trigger)}",
            f"止盈报单方式：{_format_protection_order_mode_label(session.take_profit_order_mode)}",
            f"止盈报单价格：{_format_protection_order_price_detail(session.take_profit_order_mode, session.take_profit_order_price)}",
            f"止盈滑点：{_format_optional_decimal(session.take_profit_slippage)}",
            f"止损触发：{_format_optional_decimal(session.stop_loss_trigger)}",
            f"止损报单方式：{_format_protection_order_mode_label(session.stop_loss_order_mode)}",
            f"止损报单价格：{_format_protection_order_price_detail(session.stop_loss_order_mode, session.stop_loss_order_price)}",
            f"止损滑点：{_format_optional_decimal(session.stop_loss_slippage)}",
            f"轮询秒数：{session.poll_seconds:g}",
            f"状态：{status}",
            f"启动时间：{session.started_at.strftime('%Y-%m-%d %H:%M:%S')}",
        ]
        if last_message:
            if status == "异常":
                detail_lines.extend(["", f"异常原因：{last_message}"])
                previous_message = self._last_abnormal_protection_alert.get(session.session_id, "")
                if previous_message != last_message:
                    append_log_line(
                        f"[期权保护窗口] 保护任务 {session.session_id} 进入异常状态，请关注。{last_message}"
                    )
                    self._last_abnormal_protection_alert[session.session_id] = last_message
            else:
                detail_lines.extend(["", f"最新状态：{last_message}"])
                self._last_abnormal_protection_alert.pop(session.session_id, None)
        self._detail_text.setPlainText("\n".join(detail_lines))

    def _refresh_selected_session_detail_legacy(self) -> None:
        session_id = self._selected_session_id()
        sessions = {item.session_id: item for item in self._manager.list_sessions()}
        session = sessions.get(session_id)
        if session is None:
            self._detail_text.setPlainText("请选择一条保护任务查看详情。")
            return
        self._detail_text.setPlainText(
            "\n".join(
                [
                    f"任务：{session.session_id}",
                    f"API配置：{session.api_name or '-'}",
                    f"期权合约：{session.option_inst_id}",
                    f"触发条件：{session.trigger_label}",
                    f"触发标的：{session.trigger_inst_id}",
                    f"触发价格类型：{_format_protection_trigger_price_type(session.trigger_price_type)}",
                    f"方向：{session.direction}",
                    f"持仓方向：{session.pos_side or '-'}",
                    f"止盈触发：{_format_optional_decimal(session.take_profit_trigger)}",
                    f"止盈报单方式：{_format_protection_order_mode_label(session.take_profit_order_mode)}",
                    f"止盈报单价格：{_format_protection_order_price_detail(session.take_profit_order_mode, session.take_profit_order_price)}",
                    f"止盈滑点：{_format_optional_decimal(session.take_profit_slippage)}",
                    f"止损触发：{_format_optional_decimal(session.stop_loss_trigger)}",
                    f"止损报单方式：{_format_protection_order_mode_label(session.stop_loss_order_mode)}",
                    f"止损报单价格：{_format_protection_order_price_detail(session.stop_loss_order_mode, session.stop_loss_order_price)}",
                    f"止损滑点：{_format_optional_decimal(session.stop_loss_slippage)}",
                    f"轮询秒数：{session.poll_seconds:g}",
                    f"状态：{session.status}",
                    f"启动时间：{session.started_at.strftime('%Y-%m-%d %H:%M:%S')}",
                    "",
                    f"最新状态：{session.last_message}",
                ]
            )
        )

    def _parse_positive_decimal(self, raw: str, field_name: str) -> Decimal:
        try:
            value = Decimal(raw.strip())
        except Exception as exc:
            raise ValueError(f"{field_name} 不是有效数字") from exc
        if value <= 0:
            raise ValueError(f"{field_name} 必须大于 0")
        return value

    def _parse_optional_positive_decimal(self, raw: str, field_name: str) -> Decimal | None:
        cleaned = raw.strip()
        if not cleaned:
            return None
        return self._parse_positive_decimal(cleaned, field_name)

    def _parse_nonnegative_decimal(self, raw: str, field_name: str) -> Decimal:
        cleaned = raw.strip()
        if not cleaned:
            return Decimal("0")
        try:
            value = Decimal(cleaned)
        except Exception as exc:
            raise ValueError(f"{field_name} 不是有效数字") from exc
        if value < 0:
            raise ValueError(f"{field_name} 不能小于 0")
        return value


class _OrderInstrumentMetadataThread(QThread):
    loaded = Signal(object)

    def __init__(self, inst_ids: list[str], parent: QWidget) -> None:
        super().__init__(parent)
        self._inst_ids = inst_ids

    def run(self) -> None:
        client = OkxRestClient()
        instruments = {}
        try:
            for inst_id in self._inst_ids:
                if self.isInterruptionRequested():
                    break
                try:
                    instruments[inst_id] = client.get_instrument(inst_id, prefer_cached=True)
                except Exception:
                    continue
            self.loaded.emit(instruments)
        finally:
            client.close()


class AccountPositionsHomeWidget(QWidget):
    _ui_callback = Signal(object)
    _selected_position_manual_flatten_callback = Signal(object)
    orderbook_requested = Signal(str)
    orderbook_position_requested = Signal(object)

    def __init__(self, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        active_profile_provider = getattr(parent, "active_profile_name", None)
        active_profile_name = str(active_profile_provider() or "").strip() if callable(active_profile_provider) else ""
        self._runtime = (
            load_runtime(active_profile_name)
            if active_profile_name
            else load_runtime("159") or load_runtime()
        )
        self._page_active = True
        self._profile_snapshots: dict[str, dict[str, str]] = {}
        self._unlocked_profiles: set[str] = set()
        self._last_profile_name = self._runtime.credential_profile_name if self._runtime is not None else ""
        self._profile_switch_guard = False
        self._profile_change_serial = 0
        self._profile_change_ready = False
        self._private_thread_generation = 0
        self._profile_switch_in_progress = False
        self._profile_switch_requested_target = ""
        self._profile_switch_requested_runtime = None
        self._profile_switch_requested_serial = 0
        self._profile_switch_deadline_monotonic = 0.0
        self._profile_switch_force_terminate_sent = False
        self._profile_switch_poll_timer: QTimer | None = None
        self._profile_unlock_dialog: QDialog | None = None
        self._account_feed: AccountFeedThread | None = None
        self._order_feed: OrderFeedThread | None = None
        self._order_history_feed: OrderHistoryFeedThread | None = None
        self._fill_history_feed: FillHistoryFeedThread | None = None
        self._position_history_feed: PositionHistoryFeedThread | None = None
        self._retired_threads: list[QThread] = []
        self._shutdown_in_progress = False
        self._shutdown_finish_callbacks: list[Callable[[], None]] = []
        self._shutdown_deadline_monotonic = 0.0
        self._shutdown_force_terminate_sent = False
        self._shutdown_poll_timer: QTimer | None = None
        self._history_sync_waiting_for_realtime = False
        self._history_sync_started_after_realtime = False
        self._history_sync_deferred_timer = QTimer(self)
        self._history_sync_deferred_timer.setSingleShot(True)
        self._history_sync_deferred_timer.timeout.connect(self._start_deferred_history_sync)

        self._raw_positions: list[OkxPosition] = []
        self._visible_positions: list[OkxPosition] = []
        self._orders: list[OrderStatusView] = []
        self._visible_orders: list[OrderStatusView] = []
        self._order_history_items: list[OkxTradeOrderItem] = []
        self._visible_order_history_items: list[OkxTradeOrderItem] = []
        self._fill_history_items: list[OkxFillHistoryItem] = []
        self._visible_fill_history_items: list[OkxFillHistoryItem] = []
        self._fill_history_instruments: dict[str, object] = {}
        self._fill_history_usdt_prices: dict[str, Decimal] = {}
        self._order_history_usdt_prices: dict[str, Decimal] = {}
        self._position_history_items: list[OkxPositionHistoryItem] = []
        self._visible_position_history_items: list[OkxPositionHistoryItem] = []
        self._selected_position_history_keys: set[str] = set()
        self._position_history_check_state_updating = False
        self._position_history_instruments: dict[str, object] = {}
        self._position_history_usdt_prices: dict[str, Decimal] = {}
        self._position_instruments: dict[str, object] = {}
        self._position_tickers: dict[str, object] = {}
        self._upl_usdt_prices: dict[str, Decimal] = {}
        self._account_overview: object | None = None
        self._position_row_payloads: dict[str, dict[str, object]] = {}
        self._unchecked_position_row_keys: set[str] = set()
        self._show_checked_positions_only = False
        self._position_tree_building = False
        self._visible_column_ids: set[str] = set(DEFAULT_VISIBLE_COLUMNS)
        self._tree_column_width_overrides: dict[str, int] = {}
        self._expanded_row_keys: set[str] = set()
        self._position_kline_last_bar = "1H"
        self._position_kline_window_width = 1280
        self._position_kline_window_height = 760
        self._fill_history_fetch_limit = 100
        self._position_history_fetch_limit = 300
        self._fill_export_sync_in_progress = False
        self._fill_export_pending_sources: set[str] = set()
        self._fill_export_waiting_for_other_sync = False
        self._fill_export_sync_started_at = 0.0
        self._fill_export_progress_timer = QTimer(self)
        self._fill_export_progress_timer.setInterval(1000)
        self._fill_export_progress_timer.timeout.connect(self._update_fill_export_progress_text)
        self._pending_position_export_mode: str | None = None
        self._position_export_waiting_for_other_sync = False
        self._position_history_last_sync_text = "-"
        self._position_history_filter_resetting = False
        self._current_order_canceling = False
        self._current_order_amending = False
        self._order_instrument_thread = None
        self._order_instrument_pending: set[str] = set()
        self._order_instrument_attempted: set[str] = set()
        self._order_instrument_timer = QTimer(self)
        self._order_instrument_timer.setSingleShot(True)
        self._order_instrument_timer.timeout.connect(self._start_order_instrument_fetch)
        self._selected_position_manual_flatten_running = False
        self._shared_client = OkxRestClient()
        self._realtime_store = get_shared_realtime_account_store(client=self._shared_client)
        self._realtime_store.snapshot_ready.connect(self._apply_realtime_snapshot)
        self._realtime_store.status_changed.connect(self._set_realtime_status)
        self._protection_manager = PositionProtectionManager(
            self._shared_client,
            lambda _message: None,
            state_path=option_protection_tasks_file_path(),
        )
        self._protection_dialog: PositionProtectionDialog | None = None
        self._legacy_option_tools = LegacyOptionToolsHost(parent=self, runtime_provider=lambda: self._runtime)
        self._instrument_kline_dialog: InstrumentKlineDialog | None = None
        self._ui_callback.connect(self._run_ui_callback)
        self._selected_position_manual_flatten_callback.connect(self._run_selected_position_manual_flatten_callback)

        self._current_notes: dict[str, dict[str, object]] = {}
        self._history_notes: dict[str, dict[str, object]] = {}
        self._load_position_notes()
        self._load_positions_view_prefs()

        self._build_ui()
        self._apply_compact_layout_tuning()
        self._positions_view_prefs_save_timer = QTimer(self)
        self._positions_view_prefs_save_timer.setSingleShot(True)
        self._positions_view_prefs_save_timer.timeout.connect(self._save_positions_view_prefs_now)
        self._position_history_render_timer = QTimer(self)
        self._position_history_render_timer.setSingleShot(True)
        self._position_history_render_timer.timeout.connect(self._render_position_history_table)
        self._positions_tree_render_timer = QTimer(self)
        self._positions_tree_render_timer.setSingleShot(True)
        self._positions_tree_render_timer.timeout.connect(self._render_positions_tree)
        self._refresh_profiles()
        self._populate_profile_combo()

        locked_on_start = bool(
            self._last_profile_name and profile_requires_password(self._last_profile_name, self._profile_snapshots)
        )
        if locked_on_start:
            self._account_status.setText(f"API {self._last_profile_name} 未解锁")
            self._order_status.setText("订单 WS 等待 API 解锁")
            self._summary_label.setText("当前 API 配置已加切换密码，请先解锁后再加载账户持仓。")
        else:
            if self._last_profile_name:
                self._unlocked_profiles.add(self._last_profile_name)
            self._start_private_threads()
        self._profile_change_ready = True

    def workspace_profile_name(self) -> str:
        return self._last_profile_name

    def set_page_active(self, active: bool) -> None:
        self._page_active = bool(active)
        set_interval = getattr(self._realtime_store, "set_reconcile_interval_seconds", None)
        if callable(set_interval):
            set_interval(60 if self._page_active else 300)

    def connection_snapshot(self) -> dict[str, object]:
        text = self._account_status.text().strip() if hasattr(self, "_account_status") else ""
        private_online = any(token in text for token in ("实时更新", "已通过", "WS 在线", "WS在线"))
        if "未解锁" in text:
            private_status = "账户未解锁"
        elif "失败" in text or "断" in text:
            private_status = "账户连接异常"
        else:
            private_status = "账户连接中"
        return {
            "public_online": False,
            "private_online": private_online,
            "private_status": "私有WS在线" if private_online else private_status,
        }

    def set_workspace_managed(self, managed: bool) -> None:
        visible = not bool(managed)
        self._profile_label.setVisible(visible)
        self._profile_combo.setVisible(visible)

    def _select_profile_without_signal(self, profile_name: str) -> None:
        with QSignalBlocker(self._profile_combo):
            index = self._profile_combo.findText(profile_name)
            if index >= 0:
                self._profile_combo.setCurrentIndex(index)

    def apply_workspace_profile(self, profile_name: str) -> None:
        target = profile_name.strip()
        if not target or target == self._last_profile_name:
            return
        self._unlocked_profiles.add(target)
        self._select_profile_without_signal(target)
        self._profile_change_serial += 1
        serial = self._profile_change_serial
        self._set_profile_switch_in_progress(True)
        QTimer.singleShot(0, lambda: self._apply_profile_change(target, serial))

    def _retire_thread(self, thread: QThread) -> None:
        try:
            thread.disconnect()
        except Exception:
            pass
        if thread in self._retired_threads:
            return
        self._retired_threads.append(thread)

        def _cleanup() -> None:
            if thread in self._retired_threads:
                self._retired_threads.remove(thread)
            thread.deleteLater()

        thread.finished.connect(_cleanup)

    def _flush_retired_threads(self, *, wait_ms: int = 2500, terminate_wait_ms: int = 1000) -> None:
        pending = list(self._retired_threads)
        for thread in pending:
            try:
                if thread.isRunning():
                    thread.wait(wait_ms)
                if thread.isRunning():
                    # Never force-terminate a Python QThread: Qt may stop it
                    # while it owns Python objects and corrupt the process.
                    thread.requestInterruption()
                    thread.wait(terminate_wait_ms)
            except Exception:
                pass
            try:
                if thread in self._retired_threads:
                    self._retired_threads.remove(thread)
            except Exception:
                pass
            try:
                if not thread.isRunning():
                    thread.deleteLater()
            except Exception:
                pass

    def _set_profile_switch_in_progress(self, in_progress: bool) -> None:
        self._profile_switch_in_progress = in_progress
        if hasattr(self, "_profile_combo"):
            try:
                self._profile_combo.setEnabled(not in_progress)
            except Exception:
                pass

    def _clear_profile_switch_request(self) -> None:
        timer = self._profile_switch_poll_timer
        if timer is not None and timer.isActive():
            timer.stop()
        self._profile_switch_requested_target = ""
        self._profile_switch_requested_runtime = None
        self._profile_switch_requested_serial = 0
        self._profile_switch_deadline_monotonic = 0.0
        self._profile_switch_force_terminate_sent = False
        self._set_profile_switch_in_progress(False)

    def _ensure_profile_switch_poll_timer(self) -> QTimer:
        timer = self._profile_switch_poll_timer
        if timer is not None:
            return timer
        timer = QTimer(self)
        timer.setInterval(100)
        timer.timeout.connect(self._poll_profile_switch_completion)
        self._profile_switch_poll_timer = timer
        return timer

    def _begin_profile_switch_restart(self, target: str, runtime: object, serial: int) -> None:
        if serial != self._profile_change_serial:
            self._clear_profile_switch_request()
            return
        self._profile_switch_requested_target = target
        self._profile_switch_requested_runtime = runtime
        self._profile_switch_requested_serial = serial
        self._profile_switch_deadline_monotonic = time.monotonic() + 3.0
        self._profile_switch_force_terminate_sent = False
        history_sync_manager = getattr(self, "_history_sync_manager", None)
        if history_sync_manager is not None:
            history_sync_manager.stop(
                profile_name=str(self._last_profile_name or "").strip(),
                environment=self._note_environment(),
            )
        self._account_overview = None
        if hasattr(self, "_render_account_equity"):
            self._render_account_equity()
        self._stop_private_threads(wait_ms=0)
        self._stop_order_history_thread(wait_ms=0)
        self._stop_fill_history_thread(wait_ms=0)
        self._stop_position_history_thread(wait_ms=0)
        self._poll_profile_switch_completion()

    def _poll_profile_switch_completion(self) -> None:
        running_threads: list[QThread] = []
        for thread in list(self._retired_threads):
            try:
                if thread.isRunning():
                    running_threads.append(thread)
                    continue
            except Exception:
                pass
            try:
                if thread in self._retired_threads:
                    self._retired_threads.remove(thread)
            except Exception:
                pass
            try:
                thread.deleteLater()
            except Exception:
                pass
        if running_threads:
            deadline = self._profile_switch_deadline_monotonic
            if (not self._profile_switch_force_terminate_sent) and deadline and time.monotonic() >= deadline:
                self._profile_switch_force_terminate_sent = True
                self._profile_switch_deadline_monotonic = time.monotonic() + 5.0
                for thread in running_threads:
                    try:
                        thread.requestInterruption()
                    except Exception:
                        pass
            timer = self._ensure_profile_switch_poll_timer()
            if not timer.isActive():
                timer.start()
            return
        timer = self._profile_switch_poll_timer
        if timer is not None and timer.isActive():
            timer.stop()
        if self._profile_switch_requested_serial != self._profile_change_serial:
            self._clear_profile_switch_request()
            current = self._current_profile_name()
            if current and current != self._last_profile_name:
                QTimer.singleShot(
                    0,
                    lambda current=current, serial=self._profile_change_serial: self._dispatch_profile_change(current, serial),
                )
            return
        target = self._profile_switch_requested_target
        runtime = self._profile_switch_requested_runtime
        if not target or runtime is None:
            self._clear_profile_switch_request()
            return
        self._runtime = runtime
        self._last_profile_name = target
        self._unlocked_profiles.add(target)
        self._start_private_threads()
        self._clear_profile_switch_request()

    def _stop_position_history_thread(self, *, wait_ms: int = 1600) -> None:
        thread = self._position_history_feed
        if thread is None:
            return
        try:
            thread.disconnect()
        except Exception:
            pass
        thread.stop()
        self._position_history_feed = None
        if wait_ms <= 0:
            if thread.isRunning():
                self._retire_thread(thread)
                return
            thread.deleteLater()
            return
        if thread.isRunning() and not thread.wait(wait_ms):
            self._retire_thread(thread)
            return
        thread.deleteLater()

    def _stop_order_history_thread(self, *, wait_ms: int = 1600) -> None:
        thread = self._order_history_feed
        if thread is None:
            return
        try:
            thread.disconnect()
        except Exception:
            pass
        thread.stop()
        self._order_history_feed = None
        if wait_ms <= 0:
            if thread.isRunning():
                self._retire_thread(thread)
                return
            thread.deleteLater()
            return
        if thread.isRunning() and not thread.wait(wait_ms):
            self._retire_thread(thread)
            return
        thread.deleteLater()

    def _stop_fill_history_thread(self, *, wait_ms: int = 1600) -> None:
        thread = self._fill_history_feed
        if thread is None:
            return
        try:
            thread.disconnect()
        except Exception:
            pass
        thread.stop()
        self._fill_history_feed = None
        if wait_ms <= 0:
            if thread.isRunning():
                self._retire_thread(thread)
                return
            thread.deleteLater()
            return
        if thread.isRunning() and not thread.wait(wait_ms):
            self._retire_thread(thread)
            return
        thread.deleteLater()

    def _start_order_history_refresh(self, *, force_restart: bool = False) -> None:
        if self._runtime is None:
            return
        self._request_history_sync(sources=("orders",), deep=False)

    def _start_fill_history_refresh(self, *, force_restart: bool = False) -> FillHistoryFeedThread | None:
        if self._runtime is None:
            return None
        self._request_history_sync(sources=("fills",), deep=False)
        return None

    def _start_position_history_refresh(self, *, force_restart: bool = False) -> PositionHistoryFeedThread | None:
        if self._runtime is None:
            return None
        self._request_history_sync(sources=("positions",), deep=False)
        return None

    def _request_history_sync(self, *, sources: tuple[str, ...], deep: bool) -> bool:
        manager = getattr(self, "_history_sync_manager", None)
        if manager is None or self._runtime is None:
            return False
        accepted = manager.request_sync(
            runtime=self._runtime,
            profile_name=str(self._last_profile_name or "").strip(),
            sources=sources,
            deep=deep,
            display_limits={
                "fills": self._fill_history_fetch_limit,
                "orders": 200,
                "positions": self._position_history_fetch_limit,
            },
        )
        if not accepted:
            self._set_history_sync_busy_status(sources)
        return accepted

    def _set_history_sync_busy_status(self, sources: tuple[str, ...]) -> None:
        message = "历史数据正在后台同步，请稍候..."
        if "fills" in sources and hasattr(self, "_fill_history_summary_label"):
            self._fill_history_summary_label.setText(message)
        if "orders" in sources and hasattr(self, "_order_history_summary_label"):
            self._order_history_summary_label.setText(message)
        if "positions" in sources and hasattr(self, "_position_history_summary_label"):
            self._position_history_summary_label.setText(message)

    @Slot(str, str, str, object)
    def _on_history_sync_payload(self, profile_name: str, environment: str, source: str, payload: object) -> None:
        if profile_name != str(self._last_profile_name or "").strip():
            return
        if environment != self._note_environment() or not isinstance(payload, dict):
            return
        if source == "fills":
            self._apply_fill_history_payload(payload)
        elif source == "orders":
            self._apply_order_history_payload(payload)
        elif source == "positions":
            self._apply_position_history_payload(payload)

    @Slot(str, str, str, str)
    def _on_history_sync_status(self, profile_name: str, environment: str, source: str, message: str) -> None:
        if profile_name != str(self._last_profile_name or "").strip() or environment != self._note_environment():
            return
        if source == "fills" and hasattr(self, "_fill_history_summary_label"):
            self._fill_history_summary_label.setText(message)
        elif source == "orders" and hasattr(self, "_order_history_summary_label"):
            self._order_history_summary_label.setText(message)
        elif source == "positions" and hasattr(self, "_position_history_summary_label"):
            self._position_history_summary_label.setText(message)

    @Slot(str, str, str, str)
    def _on_history_sync_failed(self, profile_name: str, environment: str, source: str, message: str) -> None:
        source_label = {
            "fills": "历史成交",
            "orders": "历史委托",
            "positions": "历史仓位",
        }.get(source, source)
        self._on_history_sync_status(
            profile_name,
            environment,
            source,
            f"{source_label}同步失败，已保留本地数据：{message}",
        )

    @Slot(str, str, object)
    def _on_history_sync_finished(self, profile_name: str, environment: str, completed: object) -> None:
        if profile_name != str(self._last_profile_name or "").strip() or environment != self._note_environment():
            return
        requested = completed.get("requested", ()) if isinstance(completed, dict) else completed
        requested_sources = {str(source) for source in requested} if isinstance(requested, (tuple, list, set)) else set()
        if self._fill_export_sync_in_progress and self._fill_export_waiting_for_other_sync:
            self._fill_export_waiting_for_other_sync = False
            QTimer.singleShot(0, lambda: self._request_history_sync(sources=("fills", "orders"), deep=False))
            return
        if self._pending_position_export_mode is not None and self._position_export_waiting_for_other_sync:
            self._position_export_waiting_for_other_sync = False
            QTimer.singleShot(0, lambda: self._request_history_sync(sources=("positions",), deep=False))
            return
        if self._fill_export_sync_in_progress and {"fills", "orders"}.intersection(requested_sources):
            for source in tuple(self._fill_export_pending_sources):
                if source in requested_sources:
                    self._mark_fill_export_source_finished(source)
        if self._pending_position_export_mode is not None and "positions" in requested_sources:
            self._finish_position_export_sync()

    @Slot()
    def _refresh_position_history(self) -> None:
        self._position_history_range_end_edit.setText(datetime.now().strftime("%Y%m%d"))
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        self._start_position_history_refresh(force_restart=True)

    @Slot()
    def _clear_position_history_thread(self) -> None:
        self._position_history_feed = None
        return

    @Slot()
    def _refresh_order_history(self) -> None:
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        self._start_order_history_refresh(force_restart=True)

    @Slot()
    def _refresh_fill_history(self) -> None:
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        self._start_fill_history_refresh(force_restart=True)

    @Slot()
    def _clear_order_history_thread(self) -> None:
        self._order_history_feed = None

    @Slot()
    def _clear_fill_history_thread(self) -> None:
        self._fill_history_feed = None
        return

        self._account_feed: AccountFeedThread | None = None
        self._order_feed: OrderFeedThread | None = None
        self._position_history_feed: PositionHistoryFeedThread | None = None

        self._raw_positions: list[OkxPosition] = []
        self._visible_positions: list[OkxPosition] = []
        self._orders: list[OrderStatusView] = []
        self._visible_orders: list[OrderStatusView] = []
        self._position_history_items: list[OkxPositionHistoryItem] = []
        self._position_history_instruments: dict[str, object] = {}
        self._position_history_usdt_prices: dict[str, Decimal] = {}
        self._position_instruments: dict[str, object] = {}
        self._position_tickers: dict[str, object] = {}
        self._upl_usdt_prices: dict[str, Decimal] = {}
        self._position_row_payloads: dict[str, dict[str, object]] = {}
        self._visible_column_ids: set[str] = set(DEFAULT_VISIBLE_COLUMNS)
        self._expanded_row_keys: set[str] = set()
        self._shared_client = OkxRestClient()
        self._protection_manager = PositionProtectionManager(
            self._shared_client,
            lambda _message: None,
            state_path=option_protection_tasks_file_path(),
        )
        self._protection_dialog: PositionProtectionDialog | None = None
        self._legacy_option_tools = LegacyOptionToolsHost(parent=self, runtime_provider=lambda: self._runtime)

        self._current_notes: dict[str, dict[str, object]] = {}
        self._history_notes: dict[str, dict[str, object]] = {}
        self._load_position_notes()

        self._build_ui()
        self._refresh_profiles()
        self._populate_profile_combo()

        locked_on_start = bool(
            self._last_profile_name and profile_requires_password(self._last_profile_name, self._profile_snapshots)
        )
        if locked_on_start:
            self._account_status.setText(f"API {self._last_profile_name} 未解锁")
            self._order_status.setText("委托 WS 等待 API 解锁")
            self._summary_label.setText("当前 API 配置已加切换密码，请先解锁后再加载账户持仓。")
        else:
            if self._last_profile_name:
                self._unlocked_profiles.add(self._last_profile_name)
            self._start_private_threads()

    def shutdown(self) -> None:
        self._stop_order_instrument_fetch()
        self._save_positions_view_prefs_now()
        self._stop_private_threads()
        self._stop_order_history_thread()
        self._stop_fill_history_thread()
        self._stop_position_history_thread()
        self._protection_manager.stop_all()
        if self._protection_dialog is not None:
            self._protection_dialog.close()
        self._legacy_option_tools.shutdown()
        try:
            self._shared_client.close()
        except Exception:
            pass
        self._flush_retired_threads()

    def begin_shutdown(self, finished: Callable[[], None] | None = None) -> None:
        self._stop_order_instrument_fetch()
        actions = getattr(self, "_order_actions", None)
        if actions is not None:
            for worker in actions.shutdown():
                if worker not in self._retired_threads:
                    self._retired_threads.append(worker)
        if finished is not None:
            self._shutdown_finish_callbacks.append(finished)
        if self._shutdown_in_progress:
            return
        self._shutdown_in_progress = True
        self._shutdown_deadline_monotonic = time.monotonic() + 3.0
        self._shutdown_force_terminate_sent = False
        self._save_positions_view_prefs_now()
        self._stop_private_threads(wait_ms=0)
        self._stop_order_history_thread(wait_ms=0)
        self._stop_fill_history_thread(wait_ms=0)
        self._stop_position_history_thread(wait_ms=0)
        self._protection_manager.stop_all()
        if self._protection_dialog is not None:
            self._protection_dialog.close()
        self._legacy_option_tools.shutdown()
        try:
            self._shared_client.close()
        except Exception:
            pass
        if self._shutdown_poll_timer is None:
            self._shutdown_poll_timer = QTimer(self)
            self._shutdown_poll_timer.setInterval(100)
            self._shutdown_poll_timer.timeout.connect(self._poll_shutdown_completion)
        self._poll_shutdown_completion()

    def _poll_shutdown_completion(self) -> None:
        pending = list(self._retired_threads)
        running_threads: list[QThread] = []
        for thread in pending:
            try:
                if thread.isRunning():
                    running_threads.append(thread)
                    continue
            except Exception:
                pass
            try:
                if thread in self._retired_threads:
                    self._retired_threads.remove(thread)
            except Exception:
                pass
            try:
                thread.deleteLater()
            except Exception:
                pass
        if not running_threads:
            if self._shutdown_poll_timer is not None:
                self._shutdown_poll_timer.stop()
            self._finish_shutdown_callbacks()
            return
        if (not self._shutdown_force_terminate_sent) and time.monotonic() >= self._shutdown_deadline_monotonic:
            self._shutdown_force_terminate_sent = True
            self._shutdown_deadline_monotonic = time.monotonic() + 5.0
            for thread in running_threads:
                try:
                    thread.requestInterruption()
                except Exception:
                    pass
        if self._shutdown_poll_timer is not None and not self._shutdown_poll_timer.isActive():
            self._shutdown_poll_timer.start()

    def _finish_shutdown_callbacks(self) -> None:
        callbacks = list(self._shutdown_finish_callbacks)
        self._shutdown_finish_callbacks.clear()
        self._shutdown_in_progress = False
        self._shutdown_force_terminate_sent = False
        self._shutdown_deadline_monotonic = 0.0
        for callback in callbacks:
            try:
                callback()
            except Exception:
                pass

    def refresh_view(self) -> None:
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        self._status_badge.setText("正在刷新...")
        # Refresh must not tear down live private feeds; rapid clicks otherwise
        # create overlapping WebSocket and account worker shutdowns.
        self._start_private_threads(force_restart=False)

    def refresh_view(self) -> None:
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        self._status_badge.setText("正在刷新...")
        self._start_private_threads(force_restart=False)

    @Slot(object)
    def _apply_position_history_payload(self, payload: object) -> None:
        if not isinstance(payload, dict):
            return
        items = payload.get("items")
        instruments = payload.get("instruments")
        usdt_prices = payload.get("usdt_prices")
        self._position_history_items = list(items) if isinstance(items, list) else []
        self._position_history_instruments = dict(instruments) if isinstance(instruments, dict) else {}
        self._position_history_usdt_prices = dict(usdt_prices) if isinstance(usdt_prices, dict) else {}
        self._position_history_last_sync_text = time.strftime("%H:%M:%S")
        self._render_position_history_table()

    def _restart_live_feeds_for_manual_refresh(self) -> None:
        self._stop_private_threads(wait_ms=0)
        self._start_private_threads(force_restart=False, start_history=True)

    def _render_position_history_table(self) -> None:
        if not hasattr(self, "_position_history_table"):
            return
        self._position_history_table.setHorizontalHeaderItem(14, QTableWidgetItem("\u5df2\u5b9e\u73b0\u6536\u76ca"))
        filtered = self._filtered_position_history_items()
        selected_key = ""
        row = self._position_history_table.currentRow()
        if row >= 0 and self._position_history_table.item(row, 0) is not None:
            selected_key = str(self._position_history_table.item(row, 0).data(Qt.ItemDataRole.UserRole) or "")
        if not selected_key and 0 <= row < len(self._visible_position_history_items):
            selected_key = self._position_history_row_key(self._visible_position_history_items[row])
        self._visible_position_history_items = filtered
        stats_text = _format_position_history_filter_stats(list(enumerate(filtered)), self._position_history_usdt_prices)
        self._position_history_summary_label.setText(
            "\n".join(
                (
                    f"历史仓位: {len(self._position_history_items)} 条 | 最近同步: {self._position_history_last_sync_text} | 当前显示: {len(filtered)}/{len(self._position_history_items)}",
                    f"筛选统计: {stats_text}",
                )
            )
        )
        stats_text = _format_position_history_filter_stats(list(enumerate(filtered)), self._position_history_usdt_prices)
        self._position_history_summary_label.setText(
            "\n".join(
                (
                    f"历史仓位: {len(self._position_history_items)} 条 | 最近同步: {self._position_history_last_sync_text} | 当前显示: {len(filtered)}/{len(self._position_history_items)}",
                    f"筛选统计: {stats_text}",
                )
            )
        )
        sorting_enabled = self._position_history_table.isSortingEnabled()
        self._position_history_table.setSortingEnabled(False)
        self._position_history_table.setRowCount(len(filtered))
        for row, item in enumerate(filtered):
            values = (
                _format_okx_ms_timestamp(item.update_time),
                _position_history_open_time_text(item),
                _position_history_holding_time_text(item),
                item.inst_id or "-",
                _format_margin_mode(item.mgn_mode or ""),
                _format_history_side(None, item.pos_side or item.direction),
                _format_position_history_trade_side(item),
                _format_position_history_price(
                    item.open_avg_price,
                    item.inst_id,
                    item.inst_type,
                    instrument=self._position_history_instruments.get(item.inst_id),
                    usdt_prices=self._position_history_usdt_prices,
                ),
                _format_position_history_price(
                    item.close_avg_price,
                    item.inst_id,
                    item.inst_type,
                    instrument=self._position_history_instruments.get(item.inst_id),
                    usdt_prices=self._position_history_usdt_prices,
                ),
                _position_history_raw_size_text(item, self._position_history_instruments, "openMaxPos", "maxPos", "openPos"),
                _position_history_raw_size_text(item, self._position_history_instruments, "closeTotalPos", "closePos", "closeSz"),
                _format_position_history_fee_cell(item, self._position_history_usdt_prices),
                _format_position_history_pnl(
                    item.realized_pnl,
                    item,
                    with_sign=True,
                    usdt_prices=self._position_history_usdt_prices,
                ),
                _position_history_status_text(item),
                _format_position_note_summary(self._position_history_note_text(item)),
            )
            self._set_table_row(self._position_history_table, row, values, left_align={3, 14})
            holding_item = self._position_history_table.item(row, 2)
            if holding_item is not None:
                holding_item = _HoldingTimeTableWidgetItem(
                    holding_item.text(),
                    _position_history_holding_hours(item),
                )
                holding_item.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
                self._position_history_table.setItem(row, 2, holding_item)
            pnl_item = self._position_history_table.item(row, 12)
            if pnl_item is not None:
                pnl_sort_value = _position_history_pnl_sort_value(item, self._position_history_usdt_prices)
                pnl_item = _PositionHistoryPnlTableWidgetItem(pnl_item.text(), pnl_sort_value)
                pnl_item.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
                if pnl_sort_value is not None:
                    pnl_item.setForeground(
                        QColor(
                            "#13803d"
                            if pnl_sort_value > 0
                            else "#c23b3b"
                            if pnl_sort_value < 0
                            else "#1f2937"
                        )
                    )
                self._position_history_table.setItem(row, 12, pnl_item)
            self._position_history_table.item(row, 0).setData(
                Qt.ItemDataRole.UserRole,
                self._position_history_row_key(item),
            )
        self._position_history_table.setSortingEnabled(sorting_enabled)
        self._restore_table_selection(
            self._position_history_table,
            filtered,
            selected_key,
            self._position_history_row_key,
        )
        self._refresh_position_history_detail()
        self._start_order_history_refresh(force_restart=True)
        self._start_fill_history_refresh(force_restart=True)

    def _build_ui(self) -> None:
        layout = QVBoxLayout(self)
        layout.setContentsMargins(6, 6, 6, 6)
        layout.setSpacing(6)

        layout.addWidget(self._build_header())
        layout.addWidget(self._build_equity_panel())
        layout.addWidget(self._build_filter_bar())
        layout.addWidget(self._build_positions_panel(), 1)

    def _apply_compact_layout_tuning(self) -> None:
        self.setStyleSheet(
            """
            QFrame#HeaderPanel,
            QFrame#EquityPanel,
            QFrame#Panel,
            QFrame#Guide {
                background: #ffffff;
                border: 1px solid #d7e0ea;
                border-radius: 7px;
            }
            QFrame#ToolbarBand {
                background: #f8fafc;
                border: 1px solid #e2e8f0;
                border-radius: 6px;
            }
            QLabel#SectionTitle {
                font-weight: 700;
                color: #0f172a;
            }
            QLabel#Subtle {
                color: #64748b;
            }
            QLabel#Badge {
                color: #075985;
                background: #e0f2fe;
                border: 1px solid #bae6fd;
                border-radius: 6px;
                padding: 2px 8px;
                font-weight: 700;
            }
            QLabel#EquityTitle {
                color: #0f172a;
                font-size: 14px;
                font-weight: 700;
            }
            QLabel#EquityMetricName {
                color: #64748b;
                font-size: 11px;
            }
            QLabel#EquityMetricValue {
                color: #0f172a;
                font-size: 14px;
                font-weight: 700;
            }
            QLabel#EquityPrimaryValue {
                color: #075985;
                font-size: 19px;
                font-weight: 800;
            }
            QLabel#EquityUpdated {
                color: #94a3b8;
                font-size: 10px;
            }
            QPushButton {
                padding: 2px 8px;
                min-height: 22px;
                border-radius: 5px;
            }
            QPushButton:hover {
                border-color: #93c5fd;
            }
            QPushButton:pressed {
                padding-top: 3px;
                padding-right: 7px;
                padding-bottom: 1px;
                padding-left: 9px;
            }
            QComboBox, QLineEdit {
                min-height: 22px;
                padding: 1px 6px;
                border-radius: 5px;
            }
            QComboBox:hover, QLineEdit:hover {
                border-color: #93c5fd;
            }
            QTabBar::tab {
                min-height: 22px;
                padding: 3px 10px;
            }
            QTabBar::tab:hover {
                color: #1d4ed8;
            }
            QTabBar::tab:pressed {
                background: #dbeafe;
            }
            QTabWidget::pane {
                border: 1px solid #d7e0ea;
                border-radius: 6px;
                top: -1px;
            }
            QHeaderView::section {
                padding: 2px 5px;
                min-height: 20px;
            }
            QHeaderView::section:hover {
                background: #f1f5f9;
            }
            QTreeWidget, QTableWidget, QTextEdit {
                border-radius: 5px;
            }
            QSplitter::handle {
                background: #dbe3ec;
                height: 5px;
            }
            """
        )
        for table in self.findChildren(QTableWidget):
            table.verticalHeader().setDefaultSectionSize(21)
        for tree in self.findChildren(QTreeWidget):
            tree.setStyleSheet(
                # Only change the selection background.  Leaving out the
                # foreground color preserves per-cell buy/sell/PnL colors.
                "QTreeView::item:selected { background: transparent; }"
                "QTreeView::item:selected:active { background: transparent; }"
                "QTreeView::item:selected:!active { background: transparent; }"
            )

    def _build_header(self) -> QWidget:
        panel = QFrame()
        panel.setObjectName("HeaderPanel")
        layout = QVBoxLayout(panel)
        layout.setContentsMargins(8, 6, 8, 6)
        layout.setSpacing(5)

        top = QHBoxLayout()
        top.setSpacing(6)
        self._status_badge = QLabel("正常")
        self._status_badge.setObjectName("Badge")
        self._account_status = QLabel("持仓读取中...")
        self._account_status.setObjectName("Subtle")
        self._order_status = QLabel("订单WS等待中...")
        self._order_status.setObjectName("Subtle")
        self._summary_label = QLabel("当前没有持仓")
        self._summary_label.setObjectName("Subtle")
        self._summary_label.setWordWrap(False)
        top.addWidget(self._status_badge)
        top.addWidget(self._account_status)
        top.addWidget(self._order_status)
        top.addWidget(self._summary_label, 1)
        top.addStretch(1)
        self._profile_label = QLabel("API配置")
        top.addWidget(self._profile_label)
        self._profile_combo = QComboBox()
        self._profile_combo.currentIndexChanged.connect(self._on_profile_changed)
        self._profile_combo.setMinimumWidth(120)
        top.addWidget(self._profile_combo)
        layout.addLayout(top)

        toolbar = QFrame()
        toolbar.setObjectName("ToolbarBand")
        actions = QHBoxLayout(toolbar)
        actions.setContentsMargins(5, 4, 5, 4)
        actions.setSpacing(4)
        for text, handler, button_attr in (
            ("刷新", self.refresh_view, ""),
            ("账户信息", self._show_account_overview, ""),
            ("展开持仓详情", self._toggle_detail_panel, "_detail_toggle_button"),
            ("折叠历史区域", self._toggle_history_panel, "_history_toggle_button"),
            ("平仓选中", self.flatten_selected_position, ""),
            ("编辑备注", self.edit_selected_position_note, ""),
            ("从选中持仓接管", self._show_not_ready_action, ""),
            ("停止接管", self._show_not_ready_action, ""),
            ("设置期权保护", self._open_position_protection_dialog, ""),
            ("展期建议", self._open_option_roll_window, ""),

            ("列设置", self.open_positions_column_window, ""),
        ):
            button = QPushButton(text)
            button.clicked.connect(handler)
            if button_attr:
                setattr(self, button_attr, button)
            actions.addWidget(button)
        actions.addStretch(1)
        layout.addWidget(toolbar)
        return panel

    def _build_equity_panel(self) -> QWidget:
        panel = QFrame()
        panel.setObjectName("EquityPanel")
        layout = QHBoxLayout(panel)
        layout.setContentsMargins(12, 8, 12, 8)
        layout.setSpacing(18)

        title = QLabel("账户权益")
        title.setObjectName("EquityTitle")
        title.setToolTip("来自当前 API 账户的余额接口 / 私有 WS 快照")
        layout.addWidget(title)

        primary = QVBoxLayout()
        primary.setSpacing(0)
        primary_name = QLabel("总权益")
        primary_name.setObjectName("EquityMetricName")
        self._equity_total_value = QLabel("- USDT")
        self._equity_total_value.setObjectName("EquityPrimaryValue")
        primary.addWidget(primary_name)
        primary.addWidget(self._equity_total_value)
        layout.addLayout(primary)

        self._equity_metric_labels: dict[str, QLabel] = {}
        for key, label_text in (
            ("available_equity", "可用权益"),
            ("adjusted_equity", "调整后权益"),
            ("unrealized_pnl", "未实现盈亏"),
            ("initial_margin", "初始保证金"),
            ("maintenance_margin", "维持保证金"),
            ("account_margin_ratio", "账户保证金率"),
        ):
            metric = QVBoxLayout()
            metric.setSpacing(0)
            name = QLabel(label_text)
            name.setObjectName("EquityMetricName")
            value = QLabel("-")
            value.setObjectName("EquityMetricValue")
            if key == "account_margin_ratio":
                value.setStyleSheet("color: #e53935; font-weight: 700;")
            self._equity_metric_labels[key] = value
            metric.addWidget(name)
            metric.addWidget(value)
            layout.addLayout(metric)

        layout.addStretch(1)
        self._equity_updated_label = QLabel("等待账户权益")
        self._equity_updated_label.setObjectName("EquityUpdated")
        layout.addWidget(self._equity_updated_label, 0, Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
        return panel

    def _render_account_equity(self) -> None:
        overview = getattr(self, "_account_overview", None)
        total = getattr(overview, "total_equity", None) if overview is not None else None
        self._equity_total_value.setText(
            f"{_format_optional_usdt_precise(total, places=2, with_sign=False)} USDT"
            if total is not None else "- USDT"
        )
        for key, label in getattr(self, "_equity_metric_labels", {}).items():
            if key == "account_margin_ratio":
                text, tooltip = _account_margin_ratio_summary(overview, getattr(self, "_raw_positions", []))
                label.setText(text)
                label.setToolTip(tooltip)
                continue
            value = getattr(overview, key, None) if overview is not None else None
            label.setText(_format_optional_usdt_precise(value, places=2, with_sign=key == "unrealized_pnl"))
        self._equity_updated_label.setText(
            "权益暂不可用" if overview is None else f"更新时间 {time.strftime('%H:%M:%S')}"
        )

    def _build_filter_bar(self) -> QWidget:
        panel = QFrame()
        panel.setObjectName("Guide")
        layout = QGridLayout(panel)
        layout.setContentsMargins(8, 6, 8, 6)
        layout.setHorizontalSpacing(8)
        layout.setVerticalSpacing(5)

        self._type_combo = QComboBox()
        for label, value in POSITION_TYPE_OPTIONS:
            self._type_combo.addItem(label, value)
        self._type_combo.currentIndexChanged.connect(self._apply_filters)

        self._option_side_combo = QComboBox()
        for label, value in POSITION_OPTION_SIDE_OPTIONS:
            self._option_side_combo.addItem(label, value)
        self._option_side_combo.currentIndexChanged.connect(self._apply_filters)

        self._keyword_edit = QLineEdit()
        self._keyword_edit.setPlaceholderText("搜索合约 / 币种 / 到期日 / 模式")
        self._keyword_edit.textChanged.connect(self._apply_filters)

        self._filter_hint = QLabel("选中期权后，可一键带入合约或到期前缀。")
        self._filter_hint.setObjectName("Subtle")

        self._apply_contract_button = QPushButton("带入合约")
        self._apply_contract_button.clicked.connect(self.apply_selected_option_to_position_search)
        self._apply_contract_button.setEnabled(False)
        self._apply_expiry_button = QPushButton("带入到期前缀")
        self._apply_expiry_button.clicked.connect(self.apply_selected_option_expiry_prefix_to_position_search)
        self._apply_expiry_button.setEnabled(False)
        self._apply_checked_button = QPushButton("带入选中")
        self._apply_checked_button.setToolTip("勾选仅暂存；点击后才显示并统计当前筛选结果中仍勾选的仓位。")
        self._apply_checked_button.clicked.connect(self.apply_checked_positions_to_filter)
        self._import_option_analysis_button = QPushButton("导入期权分析")
        self._import_option_analysis_button.setToolTip(
            "将当前筛选结果中勾选的期权、现货、永续和交割仓位导入期权分析；所有仓位必须属于相同品种，且数量和合约信息有效。"
        )
        self._import_option_analysis_button.clicked.connect(self._open_option_analysis_from_checked_positions)

        apply_button = QPushButton("应用筛选")
        apply_button.clicked.connect(self._apply_filters)
        clear_button = QPushButton("清空筛选")
        clear_button.clicked.connect(self._clear_filters)

        layout.addWidget(QLabel("类型"), 0, 0)
        layout.addWidget(self._type_combo, 0, 1)
        layout.addWidget(QLabel("期权方向"), 0, 2)
        layout.addWidget(self._option_side_combo, 0, 3)
        layout.addWidget(QLabel("搜索"), 0, 4)
        layout.addWidget(self._keyword_edit, 0, 5, 1, 3)
        layout.addWidget(self._apply_contract_button, 0, 8)
        layout.addWidget(self._apply_expiry_button, 0, 9)
        layout.addWidget(self._apply_checked_button, 0, 10)
        layout.addWidget(self._import_option_analysis_button, 0, 11)
        layout.addWidget(apply_button, 0, 12)
        layout.addWidget(clear_button, 0, 13)
        layout.addWidget(self._filter_hint, 1, 0, 1, 14)
        layout.setColumnStretch(5, 1)
        return panel

    def _build_positions_panel(self) -> QWidget:
        splitter = QSplitter(Qt.Orientation.Vertical)
        splitter.addWidget(self._build_tree_section())
        splitter.addWidget(self._build_history_tabs_v2())
        splitter.setChildrenCollapsible(False)
        splitter.setSizes([690, 340])
        self._update_panel_toggle_buttons()
        return splitter

    def _build_tree_section(self) -> QWidget:
        wrapper = QWidget()
        layout = QVBoxLayout(wrapper)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(10)

        panel = QFrame()
        panel.setObjectName("Panel")
        panel_layout = QVBoxLayout(panel)
        panel_layout.setContentsMargins(8, 7, 8, 7)
        panel_layout.setSpacing(5)

        title_row = QHBoxLayout()
        title = QLabel("当前持仓")
        title.setObjectName("SectionTitle")
        self._positions_hint = QLabel("当前显示 0 条持仓 | 点击任一行查看详情。")
        self._positions_hint.setObjectName("Subtle")
        title_row.addWidget(title)
        title_row.addStretch(1)
        self._positions_screenshot_button = QPushButton("截图到剪贴板")
        self._positions_screenshot_button.setToolTip("将当前可见的持仓页面复制到系统剪贴板。")
        self._positions_screenshot_button.clicked.connect(self._copy_current_positions_screenshot_to_clipboard)
        title_row.addWidget(self._positions_screenshot_button)
        self._orderbook_button = QPushButton("盘口交易所选合约")
        self._orderbook_button.clicked.connect(self._open_selected_in_orderbook)
        title_row.addWidget(self._orderbook_button)
        self._expand_toggle_button = QPushButton("展开全部")
        self._expand_toggle_button.clicked.connect(self._toggle_all_positions)
        title_row.addWidget(self._expand_toggle_button)
        title_row.addWidget(self._positions_hint)
        panel_layout.addLayout(title_row)

        self._position_tree = QTreeWidget()
        self._position_tree.setColumnCount(1 + len(POSITION_COLUMNS))
        self._position_tree.setHeaderLabels(["合约 / 分组", *[item[1] for item in POSITION_COLUMNS]])
        self._position_tree.setAlternatingRowColors(True)
        self._position_tree.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        self._position_tree.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self._position_tree.setItemDelegate(_PositionTreeDelegate(self._position_tree))
        self._position_tree.itemSelectionChanged.connect(self._on_position_selected)
        self._position_tree.itemChanged.connect(self._on_position_tree_item_changed)
        self._position_tree.itemDoubleClicked.connect(self._on_position_tree_clicked)
        self._position_tree.itemExpanded.connect(self._on_tree_item_expanded)
        self._position_tree.itemCollapsed.connect(self._on_tree_item_collapsed)
        self._position_tree.setRootIsDecorated(True)
        self._position_tree.setUniformRowHeights(True)
        header = self._position_tree.header()
        # Let the final remarks column fill unused monitor width so the
        # holdings table does not stop at the fixed column total.
        header.setStretchLastSection(True)
        header.setDefaultAlignment(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter)
        header_item = self._position_tree.headerItem()
        for index in range(self._position_tree.columnCount()):
            header_item.setTextAlignment(index, int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
        for index, (column_id, heading, _width, _alignment) in enumerate(POSITION_COLUMNS, start=1):
            if column_id in _COMPACT_USDT_COLUMN_IDS:
                header_item.setToolTip(index, heading.replace("\n", "") + "；数值单位为 USDT")
            if column_id in _POSITION_OPEN_VALUE_TOOLTIPS:
                header_item.setToolTip(index, _POSITION_OPEN_VALUE_TOOLTIPS[column_id])
            if column_id in {"delta", "gamma", "vega", "theta", "theta_usdt"}:
                header_item.setToolTip(index, "明细行显示该持仓的风险值；分组行显示该分组持仓的合计。")
            if column_id in _APPROX_USDT_COLUMN_IDS:
                header_item.setForeground(index, QColor(_POSITION_APPROX_USDT_COLOR))
        header.setMinimumHeight(header.fontMetrics().height() * 2 + 8)
        self._position_tree.setColumnWidth(0, DEFAULT_TREE_LABEL_WIDTH)
        for index, (_column_id, _heading, width, _alignment) in enumerate(POSITION_COLUMNS, start=1):
            self._position_tree.setColumnWidth(index, DEFAULT_TREE_COLUMN_WIDTHS.get(_column_id, width))
        self._apply_tree_column_width_overrides()
        self._apply_column_visibility()
        header.sectionResized.connect(self._schedule_positions_view_prefs_save)
        panel_layout.addWidget(self._position_tree, 1)
        layout.addWidget(panel, 1)

        self._detail_panel = QFrame()
        self._detail_panel.setObjectName("Panel")
        detail_layout = QVBoxLayout(self._detail_panel)
        detail_layout.setContentsMargins(12, 12, 12, 12)
        detail_layout.setSpacing(8)
        detail_title = QLabel("持仓详情")
        detail_title.setObjectName("SectionTitle")
        self._detail_text = QTextEdit()
        self._detail_text.setReadOnly(True)
        detail_layout.addWidget(detail_title)
        detail_layout.addWidget(self._detail_text, 1)
        self._detail_panel.setVisible(False)
        layout.addWidget(self._detail_panel)
        self._positions_screenshot_target = wrapper
        return wrapper

    def _build_history_tabs(self) -> QWidget:
        self._history_panel = QFrame()
        self._history_panel.setObjectName("Panel")
        layout = QVBoxLayout(self._history_panel)
        layout.setContentsMargins(10, 10, 10, 10)
        layout.setSpacing(8)

        self._tabs = QTabWidget()
        self._tabs.addTab(self._build_current_orders_tab(), "当前委托")
        self._tabs.addTab(self._build_placeholder_tab("动态止盈接管", "动态止盈接管区块预留，后续按旧页面完整迁移。"), "动态止盈接管")
        self._tabs.addTab(self._build_placeholder_tab("历史委托", "历史委托区块预留，后续补齐筛选和同步逻辑。"), "历史委托")
        self._tabs.addTab(self._build_placeholder_tab("历史成交", "历史成交区块预留，后续补齐筛选和同步逻辑。"), "历史成交")
        self._tabs.addTab(self._build_position_history_tab(), "历史仓位")
        layout.addWidget(self._tabs, 1)
        return self._history_panel

    def _build_current_orders_tab(self) -> QWidget:
        tab = QWidget()
        layout = QVBoxLayout(tab)
        layout.setContentsMargins(8, 8, 8, 8)
        layout.setSpacing(8)

        self._orders_summary_label = QLabel("当前委托尚未读取。")
        self._orders_summary_label.setObjectName("Subtle")
        self._orders_summary_label.setWordWrap(True)
        layout.addWidget(self._orders_summary_label)

        self._orders_table = QTableWidget(0, 11)
        self._orders_table.setHorizontalHeaderLabels(
            ("时间", "合约", "类型", "状态", "方向", "委托类型", "委托价", "委托量（币/张）", "已成交（币/张）", "交易模式", "clOrdId")
        )
        self._orders_table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self._orders_table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        self._orders_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self._orders_table.verticalHeader().setVisible(False)
        header = self._orders_table.horizontalHeader()
        header.setStretchLastSection(False)
        current_order_widths = (180, 280, 90, 145, 110, 130, 135, 200, 200, 135, 300)
        for index, width in enumerate(current_order_widths):
            header.setSectionResizeMode(index, QHeaderView.ResizeMode.Interactive)
            self._orders_table.setColumnWidth(index, width)
        self._orders_table.itemSelectionChanged.connect(self._refresh_current_order_detail)
        layout.addWidget(self._orders_table, 1)

        detail_title = QLabel("委托详情")
        detail_title.setObjectName("SectionTitle")
        self._orders_detail = QTextEdit()
        self._orders_detail.setReadOnly(True)
        self._orders_detail.setPlainText("这里会显示选中当前委托的详情。")
        layout.addWidget(detail_title)
        layout.addWidget(self._orders_detail, 1)
        return tab

    def _build_placeholder_tab(self, title_text: str, message: str) -> QWidget:
        tab = QWidget()
        layout = QVBoxLayout(tab)
        layout.setContentsMargins(8, 8, 8, 8)
        layout.setSpacing(8)
        title = QLabel(title_text)
        title.setObjectName("SectionTitle")
        detail = QTextEdit()
        detail.setReadOnly(True)
        detail.setPlainText(message)
        layout.addWidget(title)
        layout.addWidget(detail, 1)
        return tab

    def _build_position_history_tab(self) -> QWidget:
        tab = QWidget()
        layout = QVBoxLayout(tab)
        layout.setContentsMargins(8, 8, 8, 8)
        layout.setSpacing(8)

        head = QHBoxLayout()
        self._position_history_summary_label = QLabel("历史仓位尚未读取。")
        self._position_history_summary_label.setObjectName("Subtle")
        self._position_history_summary_label.setWordWrap(True)
        head.addWidget(self._position_history_summary_label, 1)
        refresh_button = QPushButton("同步历史仓位")
        refresh_button.clicked.connect(self._refresh_position_history)
        head.addWidget(refresh_button)
        layout.addLayout(head)

        self._position_history_table = QTableWidget(0, 15)
        self._position_history_table.setHorizontalHeaderLabels(
            ("平仓时间", "开仓时间", "持仓时间", "合约", "保证金模式", "持仓模式", "交易方向", "开仓均价", "平仓均价", "最大持仓（币/张）", "已平仓（币/张）", "手续费", "盈亏", "仓位状态", "备注")
        )
        self._position_history_table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self._position_history_table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        self._position_history_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self._position_history_table.verticalHeader().setVisible(False)
        header = self._position_history_table.horizontalHeader()
        header.setStretchLastSection(False)
        self._position_history_table.setSortingEnabled(True)
        position_history_widths = (180, 180, 135, 280, 120, 110, 130, 135, 135, 220, 220, 240, 240, 130, 320)
        for index, width in enumerate(position_history_widths):
            header.setSectionResizeMode(index, QHeaderView.ResizeMode.Interactive)
            self._position_history_table.setColumnWidth(index, width)
        header.setSectionResizeMode(14, QHeaderView.ResizeMode.Stretch)
        self._position_history_table.itemSelectionChanged.connect(self._refresh_position_history_detail)
        layout.addWidget(self._position_history_table, 1)

        detail_title = QLabel("历史仓位详情")
        detail_title.setObjectName("SectionTitle")
        self._position_history_detail = QTextEdit()
        self._position_history_detail.setReadOnly(True)
        self._position_history_detail.setPlainText("这里会显示选中历史仓位的详情。")
        layout.addWidget(detail_title)
        layout.addWidget(self._position_history_detail, 1)
        return tab

    def _refresh_profiles(self) -> None:
        snapshots, _selected = load_profile_snapshots()
        self._profile_snapshots = snapshots

    def _populate_profile_combo(self) -> None:
        self._profile_switch_guard = True
        with QSignalBlocker(self._profile_combo):
            self._profile_combo.clear()
            names = profile_names()
            if names:
                self._profile_combo.addItems(names)
                target = self._last_profile_name or names[0]
                index = self._profile_combo.findText(target)
                self._profile_combo.setCurrentIndex(index if index >= 0 else 0)
            else:
                self._profile_combo.addItem("未配置")
        self._profile_switch_guard = False

    def _ensure_runtime_ready(self, *, force_unlock: bool) -> bool:
        profile_name = self._current_profile_name()
        if not profile_name:
            QMessageBox.warning(self, "无法刷新", "当前未配置可用的 API Profile。")
            return False
        if force_unlock and not ensure_profile_unlocked(self, profile_name, self._profile_snapshots, self._unlocked_profiles):
            return False
        runtime = load_runtime(profile_name)
        if runtime is None:
            QMessageBox.warning(self, "无法刷新", f"API 配置 {profile_name} 不可用，请检查凭证。")
            return False
        self._runtime = runtime
        self._last_profile_name = profile_name
        return True

    def _current_profile_name(self) -> str:
        text = self._profile_combo.currentText().strip()
        return "" if text == "未配置" else text

    def _stop_private_threads(self, *, wait_ms: int = 1600) -> None:
        deferred_timer = getattr(self, "_history_sync_deferred_timer", None)
        if deferred_timer is not None:
            deferred_timer.stop()
        self._history_sync_waiting_for_realtime = False
        self._private_thread_generation += 1
        realtime_store = getattr(self, "_realtime_store", None)
        if realtime_store is not None:
            realtime_store.stop()
        for thread in (self._account_feed, self._order_feed):
            if thread is None:
                continue
            try:
                thread.disconnect()
            except Exception:
                pass
            thread.stop()
            if wait_ms <= 0:
                if thread.isRunning():
                    self._retire_thread(thread)
                    continue
                thread.deleteLater()
                continue
            if thread.isRunning() and not thread.wait(wait_ms):
                self._retire_thread(thread)
                continue
            thread.deleteLater()
        self._account_feed = None
        self._order_feed = None

    def _start_private_threads(self, *, force_restart: bool = False) -> None:
        if self._runtime is None:
            return
        if force_restart:
            self._stop_private_threads()
        elif self._account_feed is not None and self._account_feed.isRunning():
            return
        self._account_feed = AccountFeedThread(self._runtime)
        self._order_feed = OrderFeedThread(self._runtime)
        self._account_feed.positions_ready.connect(self._apply_positions_summary)
        self._account_feed.payload_ready.connect(self._apply_positions_payload)
        self._account_feed.status_changed.connect(self._set_account_status)
        self._order_feed.orders_ready.connect(self._apply_orders)
        self._order_feed.status_changed.connect(self._set_order_status)
        self._account_feed.start()
        self._order_feed.start()
        self._start_position_history_refresh(force_restart=force_restart)

    def _load_position_notes(self) -> None:
        snapshot = load_position_notes_snapshot()
        current = snapshot.get("current_notes", []) if isinstance(snapshot, dict) else []
        history = snapshot.get("history_notes", []) if isinstance(snapshot, dict) else []
        self._current_notes = {
            str(item.get("record_key", "")).strip(): dict(item)
            for item in current
            if isinstance(item, dict) and str(item.get("record_key", "")).strip()
        }
        self._history_notes = {
            str(item.get("record_key", "")).strip(): dict(item)
            for item in history
            if isinstance(item, dict) and str(item.get("record_key", "")).strip()
        }

    def _save_position_notes(self) -> None:
        save_position_notes_snapshot(
            current_notes=list(self._current_notes.values()),
            history_notes=list(self._history_notes.values()),
        )

    def _note_environment(self) -> str:
        if self._runtime is None:
            return "live"
        return str(self._runtime.environment or "live").strip().lower() or "live"

    def _current_note_text(self, position: OkxPosition) -> str:
        key = _position_note_current_key(self._last_profile_name, self._note_environment(), position)
        record = self._current_notes.get(key)
        return _normalize_position_note_text(record.get("note", "")) if isinstance(record, dict) else ""

    def _current_note_summary(self, position: OkxPosition) -> str:
        return _format_position_note_summary(self._current_note_text(position))

    def _current_note_map(self) -> dict[str, str]:
        return {_position_tree_row_id(item): self._current_note_text(item) for item in self._raw_positions}

    def _selected_payload(self) -> dict[str, object] | None:
        item = self._position_tree.currentItem()
        if item is None:
            return None
        row_key = item.data(0, Qt.ItemDataRole.UserRole)
        if not isinstance(row_key, str):
            return None
        return self._position_row_payloads.get(row_key)

    def _selected_position(self) -> OkxPosition | None:
        payload = self._selected_payload()
        if payload is None or payload.get("kind") != "position":
            return None
        position = payload.get("item")
        return position if isinstance(position, OkxPosition) else None

    def _open_selected_in_orderbook(self) -> None:
        position = self._selected_position()
        if position is None:
            QMessageBox.information(self, "盘口交易", "请先选择一个持仓合约。")
            return
        self.orderbook_position_requested.emit(position)

    def _selected_option_for_shortcut(self) -> OkxPosition | None:
        position = self._selected_position()
        if position is None or position.inst_type != "OPTION":
            return None
        return position

    def _position_action_parent(self) -> QWidget:
        return self

    @staticmethod
    def _normalize_position_manual_flatten_mode(flatten_mode: str) -> str:
        normalized = str(flatten_mode or "").strip().lower()
        if normalized in {"break_even_fee", "breakeven_fee"}:
            return "break_even_fee"
        if normalized in {"best_quote_fee", "best_quote_with_fee"}:
            return "best_quote_fee"
        if normalized in {"short_profit_fee", "seller_profit_fee"}:
            return "short_profit_fee"
        if normalized in {"short_break_even_fee", "short_breakeven_fee"}:
            return "short_break_even_fee"
        if normalized == "futures_r_target":
            return "futures_r_target"
        if normalized == "custom_limit":
            return "custom_limit"
        return "best_quote" if normalized == "best_quote" else "market"

    @staticmethod
    def _parse_positive_decimal(raw: str, field_name: str) -> Decimal:
        try:
            value = Decimal(str(raw).strip())
        except Exception as exc:
            raise ValueError(f"{field_name} 不是有效数字") from exc
        if not value.is_finite() or value <= 0:
            raise ValueError(f"{field_name} 必须大于 0")
        return value

    @staticmethod
    def _position_manual_flatten_mode_label(
        flatten_mode: str,
        fee_multiple: Decimal | None = None,
        profit_percent: Decimal | None = None,
    ) -> str:
        normalized = AccountPositionsHomeWidget._normalize_position_manual_flatten_mode(flatten_mode)
        if normalized == "break_even_fee":
            return "挂单保本+双向手续费卖出"
        if normalized == "best_quote_fee":
            multiple = fee_multiple if isinstance(fee_multiple, Decimal) and fee_multiple >= 0 else Decimal("1")
            return f"买方赚{format_decimal(multiple)}倍+双向手续费"
        if normalized == "short_profit_fee":
            percent = profit_percent if isinstance(profit_percent, Decimal) and profit_percent >= 0 else Decimal("50")
            return f"卖方扣双向手续费赚{format_decimal(percent)}%平仓"
        if normalized == "short_break_even_fee":
            return "挂单保本+双向手续费买入"
        if normalized == "futures_r_target":
            multiple = fee_multiple if isinstance(fee_multiple, Decimal) else Decimal("1")
            return f"按{format_decimal(multiple)}R挂单"
        if normalized == "custom_limit":
            return "自定义价格挂单平仓"
        return "挂买一/卖一平仓" if normalized == "best_quote" else "市价平仓"

    def _build_selected_position_manual_flatten_config(self, position: OkxPosition) -> StrategyConfig:
        runtime = self._runtime
        environment = getattr(runtime, "environment", "live") if runtime is not None else "live"
        runtime_trade_mode = getattr(runtime, "trade_mode", "cross") if runtime is not None else "cross"
        normalized_mgn_mode = str(position.mgn_mode or "").strip().lower()
        trade_mode = normalized_mgn_mode if normalized_mgn_mode in {"cross", "isolated"} else runtime_trade_mode
        position_mode = "long_short" if position.pos_side and position.pos_side.lower() != "net" else "net"
        direction = derive_position_direction(position)
        return StrategyConfig(
            inst_id=position.inst_id,
            bar="1m",
            ema_period=1,
            atr_period=1,
            atr_stop_multiplier=Decimal("1"),
            atr_take_multiplier=Decimal("1"),
            order_size=abs(position.position),
            trade_mode=trade_mode,
            signal_mode="long_only" if direction == "long" else "short_only",
            position_mode=position_mode,
            environment=environment,
            tp_sl_trigger_type="last",
            strategy_id="manual_position_flatten",
            poll_seconds=10.0,
            risk_amount=None,
            trade_inst_id=position.inst_id,
            tp_sl_mode="local_trade",
            local_tp_sl_inst_id=position.inst_id,
            entry_side_mode="follow_signal",
            run_mode="trade",
        )

    def _selected_position_close_size(self, position: OkxPosition) -> Decimal:
        base = position.avail_position
        if base is None or base == 0:
            base = position.position
        return abs(base)

    @staticmethod
    def _position_asset_symbol(position: OkxPosition) -> str:
        parts = str(position.inst_id or "").strip().upper().split("-")
        return parts[0] if parts and parts[0] else "币"

    @staticmethod
    def _position_contract_multiplier(instrument: Instrument | None) -> Decimal:
        if instrument is not None and instrument.ct_mult is not None and instrument.ct_mult > 0:
            return instrument.ct_mult
        return Decimal("1")

    @staticmethod
    def _selected_position_contract_size_to_display_amount(
        position: OkxPosition,
        instrument: Instrument | None,
        contract_size: Decimal,
    ) -> tuple[Decimal, str]:
        size = abs(contract_size)
        if position.inst_type == "SPOT":
            return size, AccountPositionsHomeWidget._position_asset_symbol(position)
        contract_value, contract_currency = _position_contract_value_snapshot(position, instrument)
        if contract_value is not None and contract_value > 0 and contract_currency:
            multiplier = AccountPositionsHomeWidget._position_contract_multiplier(instrument)
            quote_currency = contract_currency.upper()
            if quote_currency in {"USD", "USDT", "USDC"} and position.inst_type in {"FUTURES", "SWAP"}:
                reference_price = position.mark_price or position.last_price or position.avg_price
                if reference_price is not None and reference_price > 0:
                    return (size * contract_value * multiplier / reference_price), AccountPositionsHomeWidget._position_asset_symbol(position)
            return size * contract_value * multiplier, quote_currency
        return size, "张"

    def _selected_position_close_display_amount(
        self,
        position: OkxPosition,
        instrument: Instrument | None,
    ) -> tuple[Decimal, str]:
        contract_size = position.avail_position
        if contract_size is None or contract_size == 0:
            contract_size = position.position
        return AccountPositionsHomeWidget._selected_position_contract_size_to_display_amount(
            position,
            instrument,
            abs(contract_size),
        )

    @staticmethod
    def _format_amount_with_unit(amount: Decimal, unit: str) -> str:
        # Show converted coin quantities at a readable precision. Contract
        # order sizes are still rounded separately using OKX lotSz.
        normalized_unit = str(unit or "").strip().upper()
        if normalized_unit not in {"张", "CONTRACTS"}:
            quantum = Decimal("0.00000001")
            amount = amount.quantize(quantum, rounding=ROUND_HALF_UP)
        return f"{format_decimal(amount)} {unit}".strip()

    @staticmethod
    def _selected_position_order_size_text(
        position: OkxPosition,
        instrument: Instrument | None,
        order_size: Decimal,
    ) -> str:
        if position.inst_type == "SPOT":
            return AccountPositionsHomeWidget._format_amount_with_unit(
                abs(order_size),
                AccountPositionsHomeWidget._position_asset_symbol(position),
            )
        return f"{format_decimal(abs(order_size))} 张"

    @staticmethod
    def _convert_selected_position_close_coin_to_order_size(
        position: OkxPosition,
        instrument: Instrument,
        close_amount: Decimal,
    ) -> Decimal:
        if close_amount <= 0:
            raise ValueError("平仓币数必须大于 0。")
        if position.inst_type == "SPOT":
            return snap_to_increment(close_amount, instrument.lot_size, "down")

        contract_value, contract_currency = _position_contract_value_snapshot(position, instrument)
        if contract_value is None or contract_value <= 0 or not contract_currency:
            raise ValueError("当前合约缺少币数换算所需的合约面值信息，暂时无法按币数平仓。")

        multiplier = AccountPositionsHomeWidget._position_contract_multiplier(instrument)
        denominator = contract_value * multiplier
        if denominator <= 0:
            raise ValueError("当前合约缺少有效合约面值，暂时无法按币数平仓。")

        quote_currency = contract_currency.upper()
        if quote_currency in {"USD", "USDT", "USDC"} and position.inst_type in {"FUTURES", "SWAP"}:
            reference_price = position.mark_price or position.last_price or position.avg_price
            if reference_price is None or reference_price <= 0:
                raise ValueError("当前合约缺少有效参考价格，无法把币数换算成下单张数。")
            raw_size = close_amount * reference_price / denominator
        else:
            raw_size = close_amount / denominator

        return snap_to_increment(raw_size, instrument.lot_size, "down")

    def _selected_position_flatten_instrument(
        self,
        position: OkxPosition,
        *,
        allow_network: bool = True,
    ) -> Instrument:
        inst_id = str(position.inst_id or "").strip().upper()
        cached = self._position_instruments.get(inst_id)
        if isinstance(cached, Instrument):
            return cached
        get_cached_instrument = getattr(self._shared_client, "get_cached_instrument", None)
        if callable(get_cached_instrument):
            try:
                cached = get_cached_instrument(inst_id)
            except Exception:
                cached = None
            if isinstance(cached, Instrument):
                return cached
        if not allow_network:
            raise ValueError(f"{inst_id} 的合约资料尚未加载完成，请刷新持仓后重试。")
        try:
            return self._shared_client.get_instrument(inst_id, prefer_cached=False)
        except TypeError:
            return self._shared_client.get_instrument(inst_id)

    def _resolve_best_quote_flatten_price(self, instrument: Instrument, *, side: str) -> Decimal:
        order_book = None
        try:
            order_book = self._shared_client.get_order_book(instrument.inst_id, depth=5)
        except Exception:
            order_book = None
        if side == "buy":
            raw_price = order_book.bids[0][0] if order_book is not None and order_book.bids else None
            if raw_price is None or raw_price <= 0:
                raw_price = self._shared_client.get_ticker(instrument.inst_id).bid
            if raw_price is None or raw_price <= 0:
                raise ValueError(f"{instrument.inst_id} 当前缺少买一价，无法按买一挂平空单。")
            return self._snap_selected_position_flatten_price(instrument, raw_price, rounding="down")
        raw_price = order_book.asks[0][0] if order_book is not None and order_book.asks else None
        if raw_price is None or raw_price <= 0:
            raw_price = self._shared_client.get_ticker(instrument.inst_id).ask
        if raw_price is None or raw_price <= 0:
            raise ValueError(f"{instrument.inst_id} 当前缺少卖一价，无法按卖一挂平多单。")
        return self._snap_selected_position_flatten_price(instrument, raw_price, rounding="up")

    def _validate_selected_position_limit_not_marketable(
        self,
        inst_id: str,
        *,
        side: str,
        price: Decimal,
    ) -> None:
        """Reject reduce-only limits that would cross the latest opposing quote."""
        order_book = None
        try:
            order_book = self._shared_client.get_order_book(inst_id, depth=1)
        except Exception:
            order_book = None
        if side == "sell":
            opposing_price = order_book.bids[0][0] if order_book is not None and order_book.bids else None
            relation = "买一价 ≥ 挂单价"
        else:
            opposing_price = order_book.asks[0][0] if order_book is not None and order_book.asks else None
            relation = "卖一价 ≤ 挂单价"
        if opposing_price is None or opposing_price <= 0:
            try:
                opposing_price = self._shared_client.get_ticker(inst_id).last
            except Exception:
                opposing_price = None
        if opposing_price is None or opposing_price <= 0:
            raise ValueError(f"已拦截：无法读取 {inst_id} 最新盘口或成交价，无法确认挂单不会立即成交。刷新行情后重试。")
        crossed = opposing_price is not None and (
            (side == "sell" and opposing_price >= price)
            or (side == "buy" and opposing_price <= price)
        )
        if crossed:
            raise ValueError(
                f"已拦截：当前对手价 {format_decimal(opposing_price)}，挂单价 {format_decimal(price)}，"
                f"满足{relation}，该限价单可能立即成交。价格变化后请重新确认挂单。"
            )

    def _snap_selected_position_flatten_price(
        self,
        instrument: Instrument,
        price: Decimal,
        *,
        rounding: str,
    ) -> Decimal:
        if instrument.inst_type != "OPTION":
            return snap_to_increment(price, instrument.tick_size, rounding)
        family = str(instrument.inst_family or "").strip().upper()
        if not family:
            parts = instrument.inst_id.strip().upper().split("-")
            if len(parts) >= 2:
                family = f"{parts[0]}-{parts[1]}"
        if not family:
            raise ValueError(f"{instrument.inst_id} 缺少期权系列，无法获取 OKX 最小变动价格分档。")
        tick_bands = self._shared_client.get_option_tick_bands(family)
        return _snap_option_price_to_tick_bands(price, tick_bands, rounding)

    def _resolve_fee_adjusted_flatten_price(
        self,
        position: OkxPosition,
        instrument: Instrument,
        *,
        side: str,
        fee_multiple: Decimal,
        close_size: Decimal | None = None,
    ) -> Decimal:
        """Calculate the buyer's target price from opening cost plus profit and fees."""
        if side != "sell":
            raise ValueError("买方盈利倍数平仓只适用于买方开仓的多头持仓。")
        reference_price = position.avg_price
        if reference_price is None or reference_price <= 0:
            raise ValueError("当前持仓缺少有效开仓均价，无法计算双向手续费挂单价。")
        fee_rate = _break_even_taker_fee_rate(
            self._profile_snapshots.get(self._last_profile_name, {}),
            inst_type=position.inst_type,
        )
        if fee_multiple < 0:
            raise ValueError("买方盈利倍数不能小于 0。")
        close_fraction = _selected_position_close_fraction(position, close_size)
        profit_target = reference_price * (Decimal("1") + fee_multiple)
        if position.inst_type == "OPTION":
            opening_fee = _option_open_fee_per_premium_unit(
                position,
                instrument,
                open_price=reference_price,
                fallback_fee_rate=fee_rate,
            )
            adjusted_price = _option_premium_after_close_fee_reserve(
                profit_target + opening_fee / close_fraction,
                fee_rate,
            )
        else:
            opening_fee = abs(reference_price) * fee_rate
            closing_fee = abs(reference_price) * fee_rate
            adjusted_price = profit_target + opening_fee / close_fraction + closing_fee
        if adjusted_price <= 0:
            raise ValueError("买方目标平仓价不大于 0，请检查盈利倍数或开仓价。")
        return self._snap_selected_position_flatten_price(instrument, adjusted_price, rounding="up")

    def _resolve_short_profit_flatten_price(
        self,
        position: OkxPosition,
        instrument: Instrument,
        *,
        side: str,
        profit_percent: Decimal,
        close_size: Decimal | None = None,
    ) -> Decimal:
        if side != "buy":
            raise ValueError("卖方盈利比例平仓只适用于卖方开仓的空头持仓。")
        if not isinstance(profit_percent, Decimal) or profit_percent < 0 or profit_percent >= 100:
            raise ValueError("卖方盈利比例不能小于 0，且必须小于 100。")
        reference_price = position.avg_price
        if reference_price is None or reference_price <= 0:
            raise ValueError("当前持仓缺少有效开仓均价，无法计算卖方盈利比例平仓价。")
        fee_rate = _break_even_taker_fee_rate(
            self._profile_snapshots.get(self._last_profile_name, {}),
            inst_type=position.inst_type,
        )
        close_fraction = _selected_position_close_fraction(position, close_size)
        profit_ratio = profit_percent / Decimal("100")
        if position.inst_type == "OPTION":
            opening_fee = _option_open_fee_per_premium_unit(
                position,
                instrument,
                open_price=reference_price,
                fallback_fee_rate=fee_rate,
            )
            target_price = _option_premium_before_close_fee(
                # opening_fee is already normalized per contract premium unit.
                # Dividing it by the selected close fraction charges the full
                # position's opening fee to a partial close (e.g. 1 of 300 lots).
                reference_price * (Decimal("1") - profit_ratio) - opening_fee,
                fee_rate,
            )
        else:
            if profit_ratio == 0:
                # Solve E(1-f_open) = P(1+f_close) so entry/exit fees are both covered.
                target_price = reference_price * (Decimal("1") - fee_rate) / (Decimal("1") + fee_rate)
            else:
                opening_fee = abs(reference_price) * fee_rate
                closing_fee = abs(reference_price) * fee_rate
                target_price = (
                    reference_price * (Decimal("1") - profit_ratio)
                    - opening_fee / close_fraction
                    - closing_fee
                )
        if target_price <= 0:
            raise ValueError("卖方目标平仓价不大于 0，请降低盈利比例或检查开仓价/手续费。")
        return self._snap_selected_position_flatten_price(instrument, target_price, rounding="down")

    @staticmethod
    def _derive_total_equity_btc(
        total_equity: Decimal | None,
        details: tuple[object, ...] | None,
    ) -> Decimal | None:
        if total_equity is None or not isinstance(details, tuple):
            return None
        for asset in details:
            if str(getattr(asset, "ccy", "") or "").strip().upper() != "BTC":
                continue
            equity = getattr(asset, "equity", None)
            equity_usd = getattr(asset, "equity_usd", None)
            if not isinstance(equity, Decimal) or not isinstance(equity_usd, Decimal) or equity == 0:
                return None
            btc_price = abs(equity_usd) / abs(equity)
            if btc_price <= 0:
                return None
            return total_equity / btc_price
        return None

    def _prepare_selected_position_manual_flatten(
        self,
        position: OkxPosition,
        flatten_mode: str,
        *,
        close_size: Decimal | None = None,
        instrument: Instrument | None = None,
    ) -> tuple[Credentials, StrategyConfig, Instrument, Decimal, str, str | None, str, str]:
        runtime = self._runtime
        if runtime is None:
            raise ValueError("当前没有可用的 API 运行时，无法执行平仓。")
        credentials = runtime.credentials
        config = self._build_selected_position_manual_flatten_config(position)
        instrument = instrument or self._selected_position_flatten_instrument(position)
        max_close = snap_to_increment(self._selected_position_close_size(position), instrument.lot_size, "down")
        if max_close < instrument.min_size:
            raise ValueError("当前选中持仓的可平数量不足最小下单量，无法直接平仓。")
        if close_size is not None:
            max_close_amount, max_close_unit = self._selected_position_close_display_amount(position, instrument)
            requested = self._convert_selected_position_close_coin_to_order_size(position, instrument, close_size)
            if requested <= 0:
                raise ValueError("输入币数按合约最小变动单位换算后为 0，请增大数量。")
            if requested > max_close:
                raise ValueError(
                    f"平仓币数不能超过当前可平数量 {self._format_amount_with_unit(max_close_amount, max_close_unit)}。"
                )
            closeable_size = requested
        else:
            closeable_size = max_close
        direction = derive_position_direction(position)
        close_side = "sell" if direction == "long" else "buy"
        pos_side = None
        if config.position_mode == "long_short":
            normalized_pos_side = str(position.pos_side or "").strip().lower()
            pos_side = normalized_pos_side if normalized_pos_side in {"long", "short"} else direction
        normalized_mode = self._normalize_position_manual_flatten_mode(flatten_mode)
        return credentials, config, instrument, closeable_size, close_side, pos_side, direction, normalized_mode

    def _submit_selected_position_manual_flatten(
        self,
        position: OkxPosition,
        flatten_mode: str,
        *,
        close_size: Decimal | None = None,
        fee_multiple: Decimal | None = None,
        profit_percent: Decimal | None = None,
        reference_stop_price: Decimal | None = None,
        instrument: Instrument | None = None,
        custom_price: Decimal | None = None,
        expected_runtime: object | None = None,
    ) -> tuple[OkxOrderResult, Decimal | None, str]:
        prepare_kwargs: dict[str, object] = {"close_size": close_size}
        if instrument is not None:
            prepare_kwargs["instrument"] = instrument
        credentials, config, instrument, closeable_size, close_side, pos_side, _direction, normalized_mode = (
            self._prepare_selected_position_manual_flatten(position, flatten_mode, **prepare_kwargs)
        )
        if normalized_mode == "custom_limit":
            if expected_runtime is None or self._runtime is not expected_runtime:
                raise ValueError("账户已切换，请重新选择持仓后提交。")
            if instrument.inst_type != "OPTION":
                raise ValueError("自定义价格挂单仅适用于期权持仓。")
            if not isinstance(custom_price, Decimal) or not custom_price.is_finite() or custom_price <= 0:
                raise ValueError("自定义挂单价格必须是大于 0 的有效数字。")
            snapped = self._snap_selected_position_flatten_price(instrument, custom_price, rounding="down")
            if snapped != custom_price:
                raise ValueError(f"价格 {format_decimal(custom_price)} 不符合期权最小价格变动单位，请重新输入。")
            self._validate_selected_position_limit_not_marketable(position.inst_id, side=close_side, price=custom_price)
            try:
                mark_price, mark_time = self._shared_client.get_mark_price_snapshot(position.inst_id)
            except Exception as exc:
                raise ValueError("获取最新标记价失败，订单未提交，请检查网络后重试。") from exc
            age_ms = int(time.time() * 1000) - mark_time
            if not mark_price.is_finite() or mark_price <= 0 or age_ms < -5000 or age_ms > 30000:
                raise ValueError("无法取得有效的最新标记价，请刷新后重试。")
            if (close_side == "sell" and custom_price <= mark_price) or (close_side == "buy" and custom_price >= mark_price):
                requirement = "高于" if close_side == "sell" else "低于"
                raise ValueError(
                    f"已拦截：当前标记价 {format_decimal(mark_price)}，挂单价 {format_decimal(custom_price)}。"
                    f"{'买方卖出' if close_side == 'sell' else '卖方买入'}平仓价格必须{requirement}标记价。"
                )
            if self._runtime is not expected_runtime:
                raise ValueError("账户已切换，请重新选择持仓后提交。")
            result = self._shared_client.place_simple_order(
                credentials, config, inst_id=position.inst_id, side=close_side, size=closeable_size,
                ord_type="limit", pos_side=pos_side, price=custom_price, reduce_only=True, instrument=instrument,
            )
            return result, custom_price, normalized_mode
        if normalized_mode == "market" and instrument.inst_type == "OPTION":
            result = self._shared_client.place_aggressive_limit_order(
                credentials,
                config,
                instrument,
                side=close_side,
                size=closeable_size,
                pos_side=None,
            )
            return result, None, normalized_mode
        if normalized_mode in {"best_quote", "best_quote_fee", "break_even_fee", "short_profit_fee", "short_break_even_fee", "futures_r_target"}:
            if normalized_mode == "futures_r_target" or (
                normalized_mode in {"break_even_fee", "short_break_even_fee"}
                and position.inst_type in {"SWAP", "FUTURES"}
            ):
                if position.inst_type not in {"SWAP", "FUTURES"}:
                    raise ValueError("该产品暂不支持按期货 R 倍数计算。")
                is_break_even = normalized_mode != "futures_r_target"
                if not is_break_even and reference_stop_price is None:
                    raise ValueError("请确认参考止损价后再按 R 倍数挂单。")
                entry = position.avg_price
                if entry is None or entry <= 0:
                    raise ValueError("当前持仓缺少有效开仓均价，不能计算 R。")
                fee_rate = _break_even_taker_fee_rate(
                    self._profile_snapshots.get(self._last_profile_name, {}), inst_type=position.inst_type
                )
                parts = position.inst_id.upper().split("-")
                if len(parts) < 2 or parts[1] not in {"USD", "USDT", "USDC"}:
                    raise ValueError("无法确认合约结算类型，不能计算含手续费挂单价。")
                inverse = parts[1] == "USD"
                stop = reference_stop_price if not is_break_even else entry * (Decimal("0.5") if _direction == "long" else Decimal("2"))
                multiple = Decimal("0") if is_break_even else (fee_multiple if fee_multiple is not None else Decimal("1"))
                _target, adjusted, _distance = _futures_r_target_price(
                    entry, stop, multiple, fee_rate,
                    direction=_direction, inverse=inverse,
                )
                price = self._snap_selected_position_flatten_price(
                    instrument, adjusted, rounding="up" if close_side == "sell" else "down"
                )
            elif normalized_mode in {"best_quote_fee", "break_even_fee"}:
                effective_fee_multiple = fee_multiple if isinstance(fee_multiple, Decimal) and fee_multiple >= 0 else Decimal("1")
                if normalized_mode == "break_even_fee":
                    effective_fee_multiple = Decimal("0")
                price = self._resolve_fee_adjusted_flatten_price(
                    position,
                    instrument,
                    side=close_side,
                    fee_multiple=effective_fee_multiple,
                    close_size=closeable_size,
                )
            elif normalized_mode in {"short_profit_fee", "short_break_even_fee"}:
                effective_profit_percent = (
                    profit_percent
                    if isinstance(profit_percent, Decimal) and profit_percent >= 0
                    else Decimal("50")
                )
                price = self._resolve_short_profit_flatten_price(
                    position,
                    instrument,
                    side=close_side,
                    profit_percent=effective_profit_percent,
                    close_size=closeable_size,
                )
            else:
                price = self._resolve_best_quote_flatten_price(instrument, side=close_side)
            self._validate_selected_position_limit_not_marketable(
                position.inst_id,
                side=close_side,
                price=price,
            )
            result = self._shared_client.place_simple_order(
                credentials,
                config,
                inst_id=position.inst_id,
                side=close_side,
                size=closeable_size,
                ord_type="limit",
                pos_side=pos_side,
                price=price,
                reduce_only=True,
                instrument=instrument,
            )
            return result, price, normalized_mode
        result = self._shared_client.place_simple_order(
            credentials,
            config,
            inst_id=position.inst_id,
            side=close_side,
            size=closeable_size,
            ord_type="market",
            pos_side=pos_side,
            reduce_only=True,
            instrument=instrument,
        )
        return result, None, normalized_mode

    def _schedule_selected_position_manual_flatten_follow_up_refresh(self, flatten_mode: str) -> None:
        _ = self._normalize_position_manual_flatten_mode(flatten_mode)
        QTimer.singleShot(900, self._reconcile_after_selected_position_manual_flatten)

    def _reconcile_after_selected_position_manual_flatten(self) -> None:
        realtime_store = getattr(self, "_realtime_store", None)
        request_reconcile = getattr(realtime_store, "request_reconcile", None)
        if callable(request_reconcile):
            request_reconcile("manual_flatten")

    def _selected_position_manual_flatten_after(self, delay_ms: int, callback) -> None:
        if delay_ms <= 0:
            self._selected_position_manual_flatten_callback.emit(callback)
            return
        QTimer.singleShot(delay_ms, callback)

    @Slot(object)
    def _run_selected_position_manual_flatten_callback(self, callback: object) -> None:
        if callable(callback):
            callback()

    @Slot(object)
    def _run_ui_callback(self, callback: object) -> None:
        if not callable(callback):
            return
        try:
            callback()
        except Exception as exc:  # noqa: BLE001
            self._current_order_canceling = False
            QMessageBox.critical(self, "操作失败", str(exc))

    def _log_selected_position_manual_flatten(self, message: str) -> None:
        profile_name = (self._last_profile_name or self._current_profile_name() or "-").strip() or "-"
        environment = (self._note_environment() or "-").strip() or "-"
        line = f"[manual_flatten] [{profile_name}/{environment}] {message}"
        try:
            append_log_line(line)
        except Exception:
            pass
        _debug_log(line)

    def _finish_selected_position_manual_flatten_error(self, exc: Exception) -> None:
        self._selected_position_manual_flatten_running = False
        self._status_badge.setText("失败")
        message = self._selected_position_manual_flatten_exception_message(exc)
        self._summary_label.setText(message.splitlines()[0])
        # The worker already records the full traceback. Keep this final
        # status line short so the normal operation log stays readable.
        self._log_selected_position_manual_flatten(
            f"失败 | {type(exc).__name__} | {str(exc).splitlines()[0]}"
        )
        QMessageBox.warning(self, "平仓失败", message)

    def _selected_position_manual_flatten_exception_message(self, exc: Exception) -> str:
        raw = str(exc or "").strip()
        lowered = raw.lower()
        code = str(getattr(exc, "code", "") or "").strip()
        status = getattr(exc, "status", None)

        if code == "50120" or "50120" in raw or "doesn't have permission to use this function" in lowered:
            return (
                "API 权限不足，平仓订单未提交。\n\n"
                "OKX 返回：HTTP 401 / code 50120\n"
                "当前 API Key 没有使用交易下单功能的权限。\n\n"
                "请检查：\n"
                "1. API Key 是否开启 Trade/交易权限\n"
                "2. 实盘/模拟盘环境是否匹配\n"
                "3. API IP 白名单是否包含当前机器\n"
                "4. 当前账号或子账户是否具备期权交易权限\n\n"
                "本次没有创建订单，不需要重复点击平仓。详细技术信息已写入日志。"
            )
        if status == 401 or "http 401" in lowered:
            return (
                "API 授权失败，平仓订单未提交。\n\n"
                "请检查 API Key、Secret、Passphrase、Trade 权限、实盘/模拟盘环境及 IP 白名单。\n"
                "详细技术信息已写入日志。"
            )
        if "网络错误" in raw or "timed out" in lowered or "connection" in lowered:
            return f"网络请求失败，平仓订单状态未确认。\n\n{_format_network_error_message(raw)}"
        return (
            "平仓请求失败，订单未确认提交。\n\n"
            f"{_format_network_error_message(raw)}\n\n"
            "详细技术信息已写入日志。"
        )

    def _selected_position_manual_flatten_result_failed(self, result: OkxOrderResult) -> bool:
        return str(result.s_code or "").strip() not in {"", "0"}

    def _selected_position_manual_flatten_result_error_message(
        self,
        *,
        position: OkxPosition,
        result: OkxOrderResult,
        close_side_label: str,
        submit_size_text: str,
    ) -> str:
        profile_name = (self._last_profile_name or self._current_profile_name() or "-").strip() or "-"
        s_code = str(result.s_code or "").strip() or "-"
        s_msg = str(result.s_msg or "").strip() or "accepted"
        order_id = (result.ord_id or "-").strip() or "-"
        client_order_id = (result.cl_ord_id or "-").strip() or "-"
        reason = self._selected_position_manual_flatten_result_reason_text(s_code=s_code, s_msg=s_msg)
        return (
            "当前下单被交易所拒绝。\n\n"
            f"API配置：{profile_name}\n"
            f"合约：{position.inst_id}\n"
            f"平仓数量：{submit_size_text}\n"
            f"下单方向：{close_side_label}\n"
            f"订单ID：{order_id}\n"
            f"客户端单号：{client_order_id}\n"
            f"返回：sCode={s_code} | sMsg={s_msg}\n"
            f"原因解释：{reason}"
        )

    def _selected_position_manual_flatten_result_reason_text(self, *, s_code: str, s_msg: str) -> str:
        code = (s_code or "").strip()
        lowered = (s_msg or "").strip().lower()
        if code == "50120" or "doesn't have permission to use this function" in lowered:
            return (
                "这个 API Key 没有交易权限，当前更像只有查询权限。"
                "常见原因是：创建 API 时没有勾选交易权限，或该 Key 被设成只读。"
                "请到 OKX 的 API 管理里检查是否开启 Trade/交易权限。"
            )
        if "read-only" in lowered or "read only" in lowered:
            return "这个 API Key 是只读权限，不能下单。请改成带交易权限的 API Key。"
        if code == "401" or "http 401" in lowered:
            return "交易接口返回 401，当前凭证未通过授权校验。请检查 API 权限、密钥是否有效，以及当前环境是否匹配。"
        return "交易接口已拒绝本次下单。请检查 API 权限、账户模式和下单参数是否与当前账户设置一致。"

    def _finish_selected_position_manual_flatten_success(
        self,
        *,
        position: OkxPosition,
        result: OkxOrderResult,
        price: Decimal | None,
        normalized_flatten_mode: str,
        direction_label: str,
        close_side_label: str,
        submit_size_text: str,
        order_size_text: str | None = None,
        fee_multiple: Decimal | None = None,
        profit_percent: Decimal | None = None,
    ) -> None:
        self._selected_position_manual_flatten_running = False
        self._status_badge.setText("正常")
        mode_label = self._position_manual_flatten_mode_label(
            normalized_flatten_mode,
            fee_multiple,
            profit_percent,
        )
        order_id = (result.ord_id or "-").strip() or "-"
        client_order_id = (result.cl_ord_id or "-").strip() or "-"
        self._log_selected_position_manual_flatten(
            f"提交成功 | instId={position.inst_id} | mode={normalized_flatten_mode} | side={close_side_label} | "
            f"submit={submit_size_text} | orderSize={order_size_text or '-'} | ordId={order_id} | clOrdId={client_order_id} | "
            f"sCode={result.s_code or '-'} | sMsg={result.s_msg or '-'}"
        )
        message = (
            "已提交选中持仓平仓。\n\n"
            f"合约：{position.inst_id}\n"
            f"方向：{direction_label}\n"
            f"平仓币数：{submit_size_text}\n"
            f"下单方向：{close_side_label}\n"
            f"方式：{mode_label}\n"
            f"订单ID：{order_id}\n"
            f"客户端单号：{client_order_id}"
        )
        if order_size_text:
            message = f"{message}\n实际下单量：{order_size_text}"
        if normalized_flatten_mode in {"best_quote", "best_quote_fee", "short_profit_fee", "break_even_fee", "short_break_even_fee", "futures_r_target"} and price is not None:
            message = f"{message}\n挂单价：{format_decimal(price)}"
        self._schedule_selected_position_manual_flatten_follow_up_refresh(normalized_flatten_mode)
        QMessageBox.information(self, "平仓已提交", message)

    def flatten_position_for_context(self, position: OkxPosition, *, profile_name: str, environment: str, runtime: object) -> None:
        if runtime is not self._runtime or str(profile_name).strip() != str(self._last_profile_name).strip():
            raise ValueError("账户持仓页的账户上下文已变化，请刷新后重试。")
        if str(environment).strip().lower() != str(getattr(runtime, "environment", "")).strip().lower():
            raise ValueError("账户持仓页的交易环境不一致，请刷新后重试。")
        if self._current_profile_name() != str(profile_name).strip():
            raise ValueError("账户切换尚未完成，请等待账户同步后重试。")
        key_fields = ("inst_id", "inst_type", "pos_side", "mgn_mode", "position", "avail_position", "avg_price")
        matches = [
            candidate for candidate in self._visible_positions
            if all(getattr(candidate, field, None) == getattr(position, field, None) for field in key_fields)
        ]
        if len(matches) != 1:
            raise ValueError("两个页面的持仓数据尚未一致，请刷新持仓后重试。")
        self.flatten_selected_position(position_override=matches[0], expected_environment=environment)

    def flatten_selected_position(self, *, position_override: OkxPosition | None = None, expected_environment: str | None = None) -> None:
        flow_started_at = time.perf_counter()
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        if expected_environment is not None and str(getattr(self._runtime, "environment", "")).strip().lower() != str(expected_environment).strip().lower():
            raise ValueError("交易环境已变化，请刷新持仓后重试。")
        if self._selected_position_manual_flatten_running:
            QMessageBox.information(self, "平仓", "当前已有一笔选中持仓平仓在提交中，请稍候。")
            return
        position = position_override if position_override is not None else self._selected_position()
        if position is None:
            QMessageBox.information(self, "平仓", "请先在当前持仓里选中一条具体持仓。")
            return
        try:
            instrument = self._selected_position_flatten_instrument(position, allow_network=False)
            (
                _credentials,
                _config,
                _instrument,
                preview_close_size,
                preview_close_side,
                _pos_side,
                preview_direction,
                _normalized_mode,
            ) = self._prepare_selected_position_manual_flatten(position, "market", instrument=instrument)
        except Exception as exc:
            QMessageBox.critical(self, "平仓失败", str(exc))
            return

        direction_label = "多头" if preview_direction == "long" else "空头"
        close_side_label = "SELL 卖出平仓" if preview_close_side == "sell" else "BUY 买入平仓"
        hold_amount_text = self._format_amount_with_unit(
            *self._selected_position_contract_size_to_display_amount(
                position,
                instrument,
                abs(position.position),
            )
        )
        closeable_amount, closeable_unit = self._selected_position_close_display_amount(position, instrument)
        closeable_amount_text = self._format_amount_with_unit(closeable_amount, closeable_unit)
        submit_amount_text = self._format_amount_with_unit(
            *self._selected_position_contract_size_to_display_amount(
                position,
                instrument,
                preview_close_size,
            )
        )
        order_size_text = self._selected_position_order_size_text(position, instrument, preview_close_size)
        is_long_position = preview_direction == "long"
        is_option_position = position.inst_type == "OPTION"
        size_dialog = QuantityInputDialog(
            title="平仓币数",
            prompt=f"输入本次平仓币数（默认可平全部，单位：{closeable_unit}）",
            initial_value=format_decimal(closeable_amount),
            unit_text=closeable_unit,
            parent=self,
        )
        if size_dialog.exec() != QDialog.DialogCode.Accepted:
            return
        requested_close_size = size_dialog.result_text or ""
        try:
            requested_close_size = self._parse_positive_decimal(requested_close_size, "平仓币数")
            (
                _credentials,
                _config,
                _instrument,
                preview_close_size,
                preview_close_side,
                _pos_side,
                preview_direction,
                _normalized_mode,
            ) = self._prepare_selected_position_manual_flatten(
                position,
                "market",
                close_size=requested_close_size,
                instrument=instrument,
            )
            submit_amount_text = self._format_amount_with_unit(
                *self._selected_position_contract_size_to_display_amount(
                    position,
                    instrument,
                    preview_close_size,
                )
            )
            order_size_text = self._selected_position_order_size_text(position, instrument, preview_close_size)
        except Exception as exc:
            QMessageBox.critical(self, "平仓失败", str(exc))
            return

        dialog = QMessageBox(self)
        dialog.setWindowTitle("平仓选中")
        dialog.setIcon(QMessageBox.Icon.Question)
        dialog.setText(
            "\n".join(
                [
                    "请选择这次对选中持仓的平仓方式。",
                    "",
                    f"合约：{position.inst_id}",
                    f"方向：{direction_label}",
                    f"当前持仓：{hold_amount_text}",
                    f"当前可平：{closeable_amount_text}",
                    f"本次将报单平仓币数：{submit_amount_text}",
                    f"换算下单量：{order_size_text}",
                    f"实际报单方向：{close_side_label}",
                    "",
                    "说明：",
                    "1. 市价平仓会立刻按市场可成交价格报单。",
                    "2. 挂买一/卖一平仓会先挂单，未成交前持仓不会消失。",
                    "3. 平多按卖一挂单，平空按买一挂单。",
                    (
                        (
                            "4. 期权卖方按开仓权利金比例设盈利目标；期权买方按权利金变化计算。"
                            if is_option_position
                            else f"4. 期货{direction_label}按开仓均价到参考止损价的距离计算 R；保本价计入双向手续费。"
                        )
                    ),
                ]
            )
        )
        market_button = dialog.addButton("市价平仓", QMessageBox.ButtonRole.AcceptRole)
        best_quote_button = dialog.addButton("挂买一/卖一", QMessageBox.ButtonRole.ActionRole)
        custom_button = dialog.addButton("自定义价格挂单", QMessageBox.ButtonRole.ActionRole) if is_option_position else None
        fee_one_button = None
        fee_n_button = None
        break_even_button = None
        short_profit_50_button = None
        short_profit_n_button = None
        short_break_even_button = None
        action_buttons = {market_button, best_quote_button}
        if custom_button is not None:
            action_buttons.add(custom_button)
        if is_long_position:
            break_even_button = dialog.addButton("保本+双向手续费", QMessageBox.ButtonRole.ActionRole)
            fee_one_button = dialog.addButton(
                "盈利1倍+双向手续费" if is_option_position else "盈利1R+双向手续费",
                QMessageBox.ButtonRole.ActionRole,
            )
            fee_n_button = dialog.addButton(
                "盈利N倍+双向手续费" if is_option_position else "盈利NR+双向手续费",
                QMessageBox.ButtonRole.ActionRole,
            )
            action_buttons.update({break_even_button, fee_one_button, fee_n_button})
        else:
            short_break_even_button = dialog.addButton("保本+双向手续费", QMessageBox.ButtonRole.ActionRole)
            short_profit_50_button = dialog.addButton(
                "盈利50%权利金" if is_option_position else "盈利1R+双向手续费",
                QMessageBox.ButtonRole.ActionRole,
            )
            short_profit_n_button = dialog.addButton(
                "盈利N%权利金" if is_option_position else "盈利NR+双向手续费",
                QMessageBox.ButtonRole.ActionRole,
            )
            action_buttons.update({short_break_even_button, short_profit_50_button, short_profit_n_button})
        dialog.addButton(QMessageBox.StandardButton.Cancel)
        button_widths = [(market_button, 100), (best_quote_button, 125)]
        if custom_button is not None:
            button_widths.append((custom_button, 140))
        if is_long_position:
            button_widths.extend([(break_even_button, 180), (fee_one_button, 180), (fee_n_button, 180)])
        else:
            button_widths.extend([(short_break_even_button, 180), (short_profit_50_button, 180), (short_profit_n_button, 180)])
        for button, minimum_width in button_widths:
            button.setMinimumWidth(minimum_width)
        dialog.setMinimumWidth(900)
        dialog.exec()
        clicked = dialog.clickedButton()
        if clicked not in action_buttons:
            return
        flatten_mode = "market"
        fee_multiple = Decimal("0")
        profit_percent = Decimal("0")
        reference_stop_price: Decimal | None = None
        custom_price: Decimal | None = None
        expected_runtime = self._runtime
        if clicked is best_quote_button:
            flatten_mode = "best_quote"
        elif custom_button is not None and clicked is custom_button:
            requirement = "高于" if is_long_position else "低于"
            value, ok = QInputDialog.getText(
                self, "自定义价格挂单",
                f"输入 {position.inst_id} 平仓挂单价。{'买方卖出' if is_long_position else '卖方买入'}价格必须{requirement}最新标记价。",
            )
            if not ok:
                return
            try:
                custom_price = self._parse_positive_decimal(value, "自定义挂单价")
            except ValueError as exc:
                QMessageBox.warning(self, "挂单价无效", str(exc))
                return
            if QMessageBox.question(
                self, "确认自定义价格挂单",
                f"合约：{position.inst_id}\n方向：{close_side_label}\n数量：{submit_amount_text}（{order_size_text}）\n"
                f"限价：{format_decimal(custom_price)}\n\n提交前将核对最新标记价和盘口，确认提交？",
            ) != QMessageBox.StandardButton.Yes:
                return
            flatten_mode = "custom_limit"
        elif is_long_position and clicked is break_even_button:
            flatten_mode = "break_even_fee"
        elif is_long_position and clicked is fee_one_button:
            flatten_mode = "best_quote_fee" if is_option_position else "futures_r_target"
            fee_multiple = Decimal("1")
        elif is_long_position and clicked is fee_n_button:
            fee_multiple_decimals = 1
            value, ok = QInputDialog.getDouble(
                self,
                "买方盈利倍数",
                "请输入买方盈利 N 倍数：",
                2.0,
                0.0,
                1000000.0,
                fee_multiple_decimals,
            )
            if not ok:
                return
            fee_multiple = Decimal(str(value))
            flatten_mode = "best_quote_fee" if is_option_position else "futures_r_target"
        elif not is_long_position and clicked is short_break_even_button:
            flatten_mode = "short_break_even_fee"
            profit_percent = Decimal("0")
        elif not is_long_position and clicked is short_profit_50_button:
            flatten_mode = "short_profit_fee" if is_option_position else "futures_r_target"
            if is_option_position:
                profit_percent = Decimal("50")
            else:
                fee_multiple = Decimal("1")
        elif not is_long_position and clicked is short_profit_n_button and is_option_position:
            value, ok = QInputDialog.getDouble(
                self,
                "卖方盈利比例",
                "请输入扣除双向手续费后的盈利比例（%）：",
                50.0,
                0.01,
                99.99,
                2,
            )
            if not ok:
                return
            profit_percent = Decimal(str(value))
            flatten_mode = "short_profit_fee"
        elif not is_long_position and clicked is short_profit_n_button:
            value, ok = QInputDialog.getDouble(self, "盈利 R 倍数", "请输入 N 倍风险距离：", 2.0, 0.1, 1000000.0, 1)
            if not ok:
                return
            fee_multiple = Decimal(str(value))
            flatten_mode = "futures_r_target"
        if flatten_mode == "futures_r_target":
            entry = position.avg_price
            if entry is None or entry <= 0:
                QMessageBox.warning(self, "参考止损价", "持仓缺少有效开仓均价，不能计算 R。")
                return
            candidates: set[Decimal] = set()
            for order in getattr(self, "_visible_orders", []):
                if str(getattr(order, "inst_id", "") or "").upper() != position.inst_id.upper():
                    continue
                if str(getattr(order, "side", "") or "").strip().lower() != ("sell" if is_long_position else "buy"):
                    continue
                raw = getattr(order, "raw", {})
                if not isinstance(raw, dict):
                    raw = {}
                value = getattr(order, "stop_loss_trigger_price", None)
                for key in ("slTriggerPx", "stopLossTriggerPrice"):
                    if value is not None:
                        break
                    try:
                        candidate = Decimal(str(raw.get(key, "")))
                    except Exception:
                        candidate = Decimal("0")
                    if candidate > 0:
                        value = candidate
                if value is None:
                    for attach in raw.get("attachAlgoOrds", []) if isinstance(raw.get("attachAlgoOrds"), list) else []:
                        if not isinstance(attach, dict):
                            continue
                        try:
                            candidate = Decimal(str(attach.get("slTriggerPx", "")))
                        except Exception:
                            candidate = Decimal("0")
                        if candidate > 0:
                            value = candidate
                            break
                try:
                    stop = value if isinstance(value, Decimal) else Decimal(str(value))
                except Exception:
                    continue
                if stop > 0:
                    candidates.add(stop)
            candidate_text = "、".join(format_decimal(item) for item in sorted(candidates)) or "未找到当前止损候选"
            reference_text, accepted = QInputDialog.getText(
                self,
                "确认参考止损价",
                f"候选价格：{candidate_text}\n当前止损可能已上移，不一定是开仓时止损。请手动确认并输入本次参考止损价（仅用于计算，不会修改止损单）：",
            )
            if not accepted:
                return
            try:
                reference_stop_price = self._parse_positive_decimal(reference_text, "参考止损价")
                if is_long_position and reference_stop_price >= entry:
                    raise ValueError("多头参考止损价必须低于开仓均价。")
                if not is_long_position and reference_stop_price <= entry:
                    raise ValueError("空头参考止损价必须高于开仓均价。")
                fee_rate = _break_even_taker_fee_rate(
                    self._profile_snapshots.get(self._last_profile_name, {}), inst_type=position.inst_type
                )
                parts = position.inst_id.upper().split("-")
                if position.inst_type not in {"SWAP", "FUTURES"} or len(parts) < 2 or parts[1] not in {"USD", "USDT", "USDC"}:
                    raise ValueError("无法确认合约结算类型，不能计算含手续费挂单价。")
                inverse = position.inst_type in {"SWAP", "FUTURES"} and len(parts) > 1 and parts[1] == "USD"
                raw_target, adjusted_target, distance = _futures_r_target_price(
                    entry,
                    reference_stop_price,
                    fee_multiple,
                    fee_rate,
                    direction=preview_direction,
                    inverse=inverse,
                )
                order_target = self._snap_selected_position_flatten_price(
                    instrument, adjusted_target, rounding="up" if is_long_position else "down"
                )
                if QMessageBox.question(
                    self,
                    "确认 R 倍数挂单",
                    f"开仓均价：{format_decimal(entry)}\n参考止损价：{format_decimal(reference_stop_price)}\n"
                    f"风险距离：{format_decimal(distance)}\n目标：{format_decimal(fee_multiple)}R，手续费前 {format_decimal(raw_target)}\n"
                    f"双向手续费估算率：{format_decimal(fee_rate * Decimal('100'))}%\n准备挂单价：{format_decimal(order_target)}\n\n"
                    "该参考止损价仅用于本次 R 计算，不会修改止损单。确认提交？",
                ) != QMessageBox.StandardButton.Yes:
                    return
            except Exception as exc:
                QMessageBox.warning(self, "参考止损价无效", str(exc))
                return
        self._log_selected_position_manual_flatten(
            f"用户确认平仓 | instId={position.inst_id} | direction={direction_label} | closeSide={close_side_label} | "
            f"mode={flatten_mode} | profitMultiple={format_decimal(fee_multiple)} | "
            f"profitPercent={format_decimal(profit_percent)} | submit={submit_amount_text} | orderSize={order_size_text} | "
            f"previewElapsedMs={(time.perf_counter() - flow_started_at) * 1000:.1f}"
        )

        self._selected_position_manual_flatten_running = True
        self._status_badge.setText("平仓提交中...")

        def _worker() -> None:
            worker_started_at = time.perf_counter()
            try:
                self._log_selected_position_manual_flatten(
                    f"线程开始 | instId={position.inst_id} | mode={flatten_mode} | closeSizeInput={requested_close_size} | "
                    f"profitMultiple={format_decimal(fee_multiple)} | profitPercent={format_decimal(profit_percent)} | "
                    f"submit={submit_amount_text} | orderSize={order_size_text}"
                )
                custom_kwargs = (
                    {"custom_price": custom_price, "expected_runtime": expected_runtime}
                    if flatten_mode == "custom_limit" else {}
                )
                result, price, normalized_mode = self._submit_selected_position_manual_flatten(
                    position,
                    flatten_mode,
                    close_size=requested_close_size,
                    fee_multiple=fee_multiple,
                    profit_percent=profit_percent,
                    reference_stop_price=reference_stop_price,
                    instrument=instrument,
                    **custom_kwargs,
                )
                self._log_selected_position_manual_flatten(
                    f"交易所返回 | instId={position.inst_id} | mode={normalized_mode} | ordId={result.ord_id or '-'} | "
                    f"clOrdId={result.cl_ord_id or '-'} | sCode={result.s_code or '-'} | sMsg={result.s_msg or '-'} | "
                    f"price={format_decimal(price) if price is not None else '-'} | "
                    f"workerElapsedMs={(time.perf_counter() - worker_started_at) * 1000:.1f}"
                )
            except Exception as exc:
                import traceback

                self._log_selected_position_manual_flatten(
                    f"线程异常 | instId={position.inst_id} | mode={flatten_mode} | error={exc}"
                )
                trace_text = traceback.format_exc().strip()
                if trace_text:
                    try:
                        append_log_line(
                            f"[manual_flatten] traceback | instId={position.inst_id} | mode={flatten_mode}\n{trace_text}"
                        )
                    except Exception:
                        pass
                self._selected_position_manual_flatten_after(
                    0,
                    lambda exc=exc: self._finish_selected_position_manual_flatten_error(exc),
                )
                return
            if self._selected_position_manual_flatten_result_failed(result):
                error_message = self._selected_position_manual_flatten_result_error_message(
                    position=position,
                    result=result,
                    close_side_label=close_side_label,
                    submit_size_text=submit_amount_text,
                )
                self._log_selected_position_manual_flatten(
                    f"交易所拒单 | instId={position.inst_id} | mode={normalized_mode} | detail={error_message}"
                )
                self._selected_position_manual_flatten_after(
                    0,
                    lambda message=error_message: self._finish_selected_position_manual_flatten_error(RuntimeError(message)),
                )
                return
            self._selected_position_manual_flatten_after(
                0,
                lambda result=result, price=price, normalized_mode=normalized_mode, fee_multiple=fee_multiple, profit_percent=profit_percent: self._finish_selected_position_manual_flatten_success(
                    position=position,
                    result=result,
                    price=price,
                    normalized_flatten_mode=normalized_mode,
                    direction_label=direction_label,
                    close_side_label=close_side_label,
                    submit_size_text=submit_amount_text,
                    order_size_text=order_size_text,
                    fee_multiple=fee_multiple,
                    profit_percent=profit_percent,
                ),
            )

        try:
            threading.Thread(target=_worker, name="qt-selected-position-flatten", daemon=True).start()
        except RuntimeError as exc:
            self._selected_position_manual_flatten_running = False
            self._status_badge.setText("正常")
            QMessageBox.critical(self, "平仓失败", f"系统线程资源不足，无法提交平仓：{exc}")

    def _position_history_note_text(self, item: OkxPositionHistoryItem) -> str:
        key = _position_history_note_key(self._last_profile_name, self._note_environment(), item)
        record = self._history_notes.get(key)
        return _normalize_position_note_text(record.get("note", "")) if isinstance(record, dict) else ""

    def _render_position_history_table(self) -> None:
        if not hasattr(self, "_position_history_table"):
            return
        self._position_history_table.setHorizontalHeaderItem(13, QTableWidgetItem("\u5df2\u5b9e\u73b0\u6536\u76ca"))
        selected_row = self._position_history_table.currentRow()
        selected_key = None
        if 0 <= selected_row < len(self._position_history_items):
            current = self._position_history_items[selected_row]
            selected_key = (current.update_time, current.inst_id, current.pos_side, current.direction)
        self._position_history_table.setRowCount(len(self._position_history_items))
        for row, item in enumerate(self._position_history_items):
            values = (
                _format_okx_ms_timestamp(item.update_time),
                _position_history_open_time_text(item),
                _position_history_holding_time_text(item),
                item.inst_id or "-",
                _format_margin_mode(item.mgn_mode or ""),
                _format_history_side(None, item.pos_side or item.direction),
                _format_position_history_trade_side(item),
                _format_position_history_price(
                    item.open_avg_price,
                    item.inst_id,
                    item.inst_type,
                    instrument=self._position_history_instruments.get(item.inst_id),
                    usdt_prices=self._position_history_usdt_prices,
                ),
                _format_position_history_price(
                    item.close_avg_price,
                    item.inst_id,
                    item.inst_type,
                    instrument=self._position_history_instruments.get(item.inst_id),
                    usdt_prices=self._position_history_usdt_prices,
                ),
                _position_history_raw_size_text(item, self._position_history_instruments, "openMaxPos", "maxPos", "openPos"),
                _position_history_raw_size_text(item, self._position_history_instruments, "closeTotalPos", "closePos", "closeSz"),
                _format_position_history_fee_cell(item, self._position_history_usdt_prices),
                _format_position_history_pnl(
                    item.realized_pnl,
                    item,
                    with_sign=True,
                    usdt_prices=self._position_history_usdt_prices,
                ),
                _position_history_status_text(item),
                _format_position_note_summary(self._position_history_note_text(item)),
            )
            for column, value in enumerate(values):
                cell = QTableWidgetItem(str(value))
                if column not in {3, 14}:
                    cell.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
                self._position_history_table.setItem(row, column, cell)
            holding_item = self._position_history_table.item(row, 2)
            if holding_item is not None:
                holding_item = _HoldingTimeTableWidgetItem(
                    holding_item.text(),
                    _position_history_holding_hours(item),
                )
                holding_item.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
                self._position_history_table.setItem(row, 2, holding_item)
            pnl_item = self._position_history_table.item(row, 12)
            if pnl_item is not None:
                pnl_sort_value = _position_history_pnl_sort_value(item, self._position_history_usdt_prices)
                pnl_item = _PositionHistoryPnlTableWidgetItem(pnl_item.text(), pnl_sort_value)
                pnl_item.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
                if pnl_sort_value is not None:
                    pnl_item.setForeground(
                        QColor(
                            "#13803d"
                            if pnl_sort_value > 0
                            else "#c23b3b"
                            if pnl_sort_value < 0
                            else "#1f2937"
                        )
                    )
                self._position_history_table.setItem(row, 12, pnl_item)
        self._position_history_summary_label.setText(f"历史仓位：{len(self._position_history_items)} 条")
        target_row = -1
        if selected_key is not None:
            for index, item in enumerate(self._position_history_items):
                key = (item.update_time, item.inst_id, item.pos_side, item.direction)
                if key == selected_key:
                    target_row = index
                    break
        elif self._position_history_items:
            target_row = 0
        if target_row >= 0:
            self._position_history_table.selectRow(target_row)
        else:
            self._position_history_detail.setPlainText("这里会显示选中历史仓位的详情。")
        self._refresh_position_history_detail()

    def _open_position_protection_dialog(self) -> None:
        position = self._selected_option_for_shortcut()
        if position is None:
            QMessageBox.information(self, "设置期权保护", "请先在当前持仓里选中一条期权仓位。")
            return
        if self._protection_dialog is None:
            self._protection_dialog = PositionProtectionDialog(
                manager=self._protection_manager,
                client=self._shared_client,
                runtime_provider=lambda: self._runtime,
                selected_option_provider=self._selected_option_for_shortcut,
                notifier_provider=lambda: _build_optional_protection_notifier(
                    self._last_profile_name or self._current_profile_name() or None
                ),
                parent=None,
            )
            self._protection_dialog.setWindowFlag(Qt.WindowType.Window, True)
            self._protection_dialog.destroyed.connect(lambda *_args: setattr(self, "_protection_dialog", None))
        self._protection_dialog._safe_refresh_from_selection(force=True, context="open_dialog")
        self._protection_dialog.show()
        self._protection_dialog.raise_()
        self._protection_dialog.activateWindow()

    def _open_option_roll_window(self) -> None:
        position = self._selected_option_for_shortcut()
        if position is None:
            QMessageBox.information(self, "\u5c55\u671f\u5efa\u8bae", "\u8bf7\u5148\u5728\u5f53\u524d\u6301\u4ed3\u4e2d\u9009\u4e2d\u4e00\u6761\u671f\u6743\u6301\u4ed3\u3002")
            return
        if not is_short_option_position(position):
            QMessageBox.information(self, "\u5c55\u671f\u5efa\u8bae", "\u5c55\u671f\u5efa\u8bae\u76ee\u524d\u4ec5\u652f\u6301\u671f\u6743\u5356\u51fa\u65b9\u5411\u6301\u4ed3\u3002")
            return
        instrument = self._position_instruments.get(position.inst_id)
        if instrument is None:
            try:
                instrument = self._shared_client.get_instrument(position.inst_id)
            except Exception as exc:
                QMessageBox.critical(self, "\u5c55\u671f\u5efa\u8bae", f"\u8bfb\u53d6\u5408\u7ea6\u4fe1\u606f\u5931\u8d25\uff1a{exc}")
                return
        ticker = self._position_tickers.get(position.inst_id)
        if ticker is None:
            try:
                ticker = self._shared_client.get_ticker(position.inst_id)
            except Exception as exc:
                QMessageBox.critical(self, "\u5c55\u671f\u5efa\u8bae", f"\u8bfb\u53d6\u884c\u60c5\u5931\u8d25\uff1a{exc}")
                return
        dialog = getattr(self, "_option_roll_dialog", None)
        if dialog is not None:
            dialog.close()
        self._option_roll_dialog = OptionRollQtDialog(
            client=self._shared_client,
            position=position,
            instrument=instrument,
            ticker=ticker,
            api_name=self._last_profile_name or "",
            send_to_strategy=self._send_option_roll_to_strategy,
            parent=self,
        )
        self._option_roll_dialog.destroyed.connect(lambda *_args: setattr(self, "_option_roll_dialog", None))
        self._option_roll_dialog.show()
        self._option_roll_dialog.raise_()
        self._option_roll_dialog.activateWindow()

    def _send_option_roll_to_strategy(self, payload: object) -> None:
        from roll_terminal_qt.option_strategy_window import OptionStrategyQtWindow

        window = getattr(self, "_option_strategy_window", None)
        if window is None:
            window = OptionStrategyQtWindow(profile_name=self._last_profile_name or "")
            window.destroyed.connect(lambda *_args: setattr(self, "_option_strategy_window", None))
            self._option_strategy_window = window
        else:
            window.apply_workspace_profile(self._last_profile_name or "")
        window.load_roll_transfer_payload(payload)
        window.show()
        window.raise_()
        window.activateWindow()

    def edit_selected_position_note(self) -> None:
        position = self._selected_position()
        if position is None:
            QMessageBox.information(self, "备注", "请先在当前持仓里选中一条具体持仓。")
            return
        dialog = NoteEditorDialog(
            title="编辑持仓备注",
            prompt=f"为 {position.inst_id} 填写备注。留空后保存会清空当前持仓备注。",
            initial_value=self._current_note_text(position),
            parent=self,
        )
        if dialog.exec() != QDialog.DialogCode.Accepted:
            return
        record_key = _position_note_current_key(self._last_profile_name, self._note_environment(), position)
        if dialog.result_text:
            previous = self._current_notes.get(record_key)
            record = _build_current_position_note_record(
                profile_name=self._last_profile_name,
                environment=self._note_environment(),
                position=position,
                note=dialog.result_text,
                now_ms=int(time.time() * 1000),
                previous=previous,
            )
            if record is not None:
                self._current_notes[record_key] = record
        else:
            self._current_notes.pop(record_key, None)
        self._save_position_notes()
        with measure_ui_step("positions_apply", rows=len(self._raw_positions)):
            self._render_positions_tree()

    def open_positions_column_window(self) -> None:
        dialog = ColumnSettingsDialog(
            column_defs=POSITION_COLUMNS,
            visible_columns=set(self._visible_column_ids),
            toggle_callback=self._toggle_column_visibility,
            parent=self,
        )
        dialog.exec()

    def _toggle_column_visibility(self, column_id: str) -> None:
        if column_id in self._visible_column_ids:
            if len(self._visible_column_ids) > 1:
                self._visible_column_ids.remove(column_id)
        else:
            self._visible_column_ids.add(column_id)
        self._apply_column_visibility()
        self._schedule_positions_view_prefs_save()

    def _apply_column_visibility(self) -> None:
        has_option_positions = any(
            str(position.inst_type or "").strip().upper() == "OPTION"
            for position in getattr(self, "_visible_positions", self._raw_positions)
        )
        has_displayable_delta = any(
            _position_delta_is_displayable(position)
            for position in getattr(self, "_visible_positions", self._raw_positions)
        )
        for index, (column_id, _heading, _width, _alignment) in enumerate(POSITION_COLUMNS, start=1):
            hidden = column_id not in self._visible_column_ids
            if column_id in _OPTION_ONLY_COLUMN_IDS and not has_option_positions:
                hidden = True
            if column_id == "delta" and not has_displayable_delta:
                hidden = True
            self._position_tree.setColumnHidden(index, hidden)

    def _load_positions_view_prefs(self) -> None:
        try:
            snapshot = load_account_positions_home_view_prefs()
        except Exception:
            return
        raw_visible_columns = snapshot.get("visible_columns")
        if isinstance(raw_visible_columns, list):
            loaded_visible_columns = {
                str(item).strip()
                for item in raw_visible_columns
                if str(item).strip() in {column_id for column_id, *_rest in POSITION_COLUMNS}
            }
            try:
                prefs_version = int(snapshot.get("version", 1) or 1)
            except (TypeError, ValueError):
                prefs_version = 1
            if prefs_version < 2:
                loaded_visible_columns.add("estimated_close_fee")
            if prefs_version < 3:
                loaded_visible_columns.add("pos_contracts")
            if prefs_version < 4:
                loaded_visible_columns.add("option_premium")
            if loaded_visible_columns:
                self._visible_column_ids = loaded_visible_columns
        raw_tree_column_widths = snapshot.get("tree_column_widths")
        if isinstance(raw_tree_column_widths, dict):
            self._tree_column_width_overrides = {
                str(key).strip(): int(value)
                for key, value in raw_tree_column_widths.items()
                if str(key).strip() and str(value).strip().isdigit() and int(value) > 0
            }
        raw_position_kline_bar = str(snapshot.get("position_kline_bar") or "").strip()
        if raw_position_kline_bar in {bar for _text, bar in POSITION_KLINE_BAR_OPTIONS}:
            self._position_kline_last_bar = raw_position_kline_bar
        try:
            loaded_width = int(str(snapshot.get("position_kline_window_width", self._position_kline_window_width)).strip())
            if loaded_width > 0:
                self._position_kline_window_width = loaded_width
        except Exception:
            pass
        try:
            loaded_height = int(str(snapshot.get("position_kline_window_height", self._position_kline_window_height)).strip())
            if loaded_height > 0:
                self._position_kline_window_height = loaded_height
        except Exception:
            pass

    def _apply_tree_column_width_overrides(self) -> None:
        if not hasattr(self, "_position_tree"):
            return
        label_width = self._tree_column_width_overrides.get("__label__")
        if label_width:
            self._position_tree.setColumnWidth(0, label_width)
        for index, (column_id, _heading, _width, _alignment) in enumerate(POSITION_COLUMNS, start=1):
            width = self._tree_column_width_overrides.get(column_id)
            if width:
                self._position_tree.setColumnWidth(index, width)

    @Slot()
    def _schedule_positions_view_prefs_save(self, *_args: object) -> None:
        if not hasattr(self, "_positions_view_prefs_save_timer"):
            return
        self._positions_view_prefs_save_timer.start(400)

    def _collect_tree_column_widths(self) -> dict[str, int]:
        if not hasattr(self, "_position_tree"):
            return dict(self._tree_column_width_overrides)
        widths = {"__label__": self._position_tree.columnWidth(0)}
        for index, (column_id, _heading, _width, _alignment) in enumerate(POSITION_COLUMNS, start=1):
            widths[column_id] = self._position_tree.columnWidth(index)
        return widths

    @Slot()
    def _save_positions_view_prefs_now(self) -> None:
        if hasattr(self, "_positions_view_prefs_save_timer") and self._positions_view_prefs_save_timer.isActive():
            self._positions_view_prefs_save_timer.stop()
        try:
            save_account_positions_home_view_prefs(
                visible_columns=sorted(self._visible_column_ids),
                tree_column_widths=self._collect_tree_column_widths(),
                position_kline_bar=self._position_kline_last_bar,
                position_kline_window_width=self._position_kline_window_width,
                position_kline_window_height=self._position_kline_window_height,
            )
        except Exception:
            return

    def refresh_global_font(self) -> None:
        """Refresh explicit position-tree fonts after the app font changes."""
        tree = getattr(self, "_position_tree", None)
        app = QApplication.instance()
        if tree is None or app is None:
            return
        tree.setFont(QFont(app.font()))
        tree.header().setFont(QFont(app.font()))
        self._render_positions_tree()

    def _visible_position_list(self) -> list[OkxPosition]:
        inst_type = str(self._type_combo.currentData() or "").strip().upper()
        keyword = self._keyword_edit.text()
        option_side = str(self._option_side_combo.currentData() or "").strip()
        positions = _filter_positions(
            self._raw_positions,
            inst_type=inst_type,
            keyword=keyword,
            note_texts=self._current_note_map(),
        )
        if option_side:
            positions = [
                item
                for item in positions
                if str(item.inst_type or "").strip().upper() == "OPTION"
                and (
                    _format_option_trade_side_display(item) == option_side
                    or (
                        option_side in {"购", "沽"}
                        and _format_option_trade_side_display(item).endswith(option_side)
                    )
                )
            ]
        if self._show_checked_positions_only:
            positions = self._checked_positions(positions)
        return positions

    def _is_position_checked(self, position: OkxPosition) -> bool:
        return _position_tree_row_id(position) not in self._unchecked_position_row_keys

    def _checked_positions(self, positions: list[OkxPosition]) -> list[OkxPosition]:
        return [item for item in positions if self._is_position_checked(item)]

    def _render_positions_tree(self) -> None:
        self._visible_positions = self._visible_position_list()
        self._apply_column_visibility()
        selected_key = ""
        current = self._position_tree.currentItem()
        if current is not None:
            data = current.data(0, Qt.ItemDataRole.UserRole)
            if isinstance(data, str):
                selected_key = data

        self._position_tree_building = True
        tree_signals_were_blocked = self._position_tree.blockSignals(True)
        self._position_tree.clear()
        self._position_row_payloads.clear()
        groups = _group_positions_for_tree(self._visible_positions)
        option_fills = _load_option_opening_fills(self._last_profile_name, self._note_environment())
        bold_font = QFont(self._position_tree.font())
        bold_font.setBold(True)
        current_profile = self._profile_snapshots.get(self._last_profile_name, {})

        def fee_rate_for(inst_type: str) -> Decimal:
            return _break_even_taker_fee_rate(current_profile, inst_type=inst_type)

        for asset_label, buckets in groups.items():
            asset_id = _asset_group_row_id(asset_label)
            asset_positions = [item for bucket in buckets.values() for item in bucket]
            selected_asset_positions = self._checked_positions(asset_positions)
            asset_metrics = _aggregate_position_metrics(
                selected_asset_positions, self._upl_usdt_prices, self._position_instruments, option_fills=option_fills,
            )
            if not any(_position_delta_is_displayable(item) for item in selected_asset_positions):
                asset_metrics["delta"] = None
            asset_metrics["estimated_close_fee"] = _format_group_estimated_close_fee(
                selected_asset_positions,
                self._position_instruments,
                self._position_tickers,
                self._upl_usdt_prices,
                fee_rate_for=fee_rate_for,
            )
            asset_item = self._make_tree_item(
                row_key=asset_id,
                label=f"{asset_label} 风险单元",
                values=_group_row_values_with_break_even("组合", asset_metrics),
                kind="group",
                payload_item=selected_asset_positions,
                payload_metrics=asset_metrics,
            )
            _apply_position_pnl_colors(asset_item, asset_metrics)
            for column in range(self._position_tree.columnCount()):
                asset_item.setFont(column, bold_font)
            self._position_tree.addTopLevelItem(asset_item)
            asset_item.setExpanded(asset_id in self._expanded_row_keys)

            for bucket_label, bucket_positions in buckets.items():
                if bucket_label == "__DIRECT__":
                    for position in bucket_positions:
                        asset_item.addChild(self._build_position_item(position, option_fills=option_fills))
                    continue
                bucket_id = _bucket_group_row_id(asset_label, bucket_label)
                selected_bucket_positions = self._checked_positions(bucket_positions)
                bucket_metrics = _aggregate_position_metrics(
                    selected_bucket_positions,
                    self._upl_usdt_prices,
                    self._position_instruments,
                    option_fills=option_fills,
                )
                if not any(_position_delta_is_displayable(item) for item in selected_bucket_positions):
                    bucket_metrics["delta"] = None
                bucket_metrics["estimated_close_fee"] = _format_group_estimated_close_fee(
                    selected_bucket_positions,
                    self._position_instruments,
                    self._position_tickers,
                    self._upl_usdt_prices,
                    fee_rate_for=fee_rate_for,
                )
                bucket_item = self._make_tree_item(
                    row_key=bucket_id,
                    label=bucket_label,
                    values=_group_row_values_with_break_even("分组", bucket_metrics),
                    kind="group",
                    payload_item=selected_bucket_positions,
                    payload_metrics=bucket_metrics,
                )
                _apply_position_pnl_colors(bucket_item, bucket_metrics)
                bucket_item.setFont(0, bold_font)
                for column_id in ("upl", "upl_usdt"):
                    bucket_item.setFont(_POSITION_TREE_COLUMN_INDEX[column_id], bold_font)
                asset_item.addChild(bucket_item)
                bucket_item.setExpanded(bucket_id in self._expanded_row_keys)
                for position in bucket_positions:
                    bucket_item.addChild(self._build_position_item(position, option_fills=option_fills))

        self._position_tree.blockSignals(tree_signals_were_blocked)
        self._position_tree_building = False
        self._positions_hint.setText(f"当前显示 {len(self._visible_positions)} 条持仓 | 点击任一行查看详情。")
        self._update_summary_text()
        self._restore_tree_selection(selected_key)
        self._update_filter_shortcuts()
        self._sync_order_watchlist()
        self._visible_orders = list(self._orders)
        self._refresh_current_orders_table()
        self._refresh_detail()
        self._update_expand_toggle_button()

    def _make_tree_item(
        self,
        *,
        row_key: str,
        label: str,
        values: tuple[str, ...],
        kind: str,
        payload_item: object,
        payload_metrics: dict[str, object] | None,
    ) -> QTreeWidgetItem:
        display_values = list(values)
        original_values = list(values)
        for index, (column_id, *_rest) in enumerate(POSITION_COLUMNS):
            placeholder = str(display_values[index]).strip()
            if placeholder in {"--", "-"}:
                display_values[index] = ""
            elif column_id == "option_side" and placeholder.replace(" ", "") == "-:-|-:-":
                display_values[index] = ""
            if column_id in {"upl", "market_value"}:
                # Full-width brackets include visible side bearing, making
                # right-aligned position rows appear inset from group rows.
                display_values[index] = str(display_values[index]).strip().replace("（", "(").replace("）", ")")
            if column_id in _COMPACT_USDT_COLUMN_IDS:
                display_values[index] = str(display_values[index]).removesuffix(" USDT")
        item = QTreeWidgetItem([label, *display_values])
        item.setData(0, Qt.ItemDataRole.UserRole, row_key)
        self._position_row_payloads[row_key] = {
            "kind": kind,
            "label": label,
            "item": payload_item,
            "metrics": payload_metrics,
        }
        if kind == "group":
            item.setFlags(item.flags() & ~Qt.ItemFlag.ItemIsUserCheckable)
        force_right_align = {"upl", "market_value"}
        for index, (column_id, _heading, _width, alignment) in enumerate(POSITION_COLUMNS, start=1):
            if column_id in force_right_align:
                alignment = Qt.AlignmentFlag.AlignRight
            item.setTextAlignment(index, int(alignment | Qt.AlignmentFlag.AlignVCenter))
        for index, column_id in enumerate((column_id for column_id, *_rest in POSITION_COLUMNS), start=1):
            if column_id in _COMPACT_USDT_COLUMN_IDS and display_values[index - 1] != original_values[index - 1]:
                item.setToolTip(index, str(original_values[index - 1]))
            if column_id in _APPROX_USDT_COLUMN_IDS:
                item.setForeground(index, QColor(_POSITION_APPROX_USDT_COLOR))
        return item

    def _build_position_item(
        self, position: OkxPosition, *, option_fills: dict[str, tuple[OkxFillHistoryItem, ...]] | None = None,
    ) -> QTreeWidgetItem:
        row_key = _position_tree_row_id(position)
        label = position.inst_id
        if position.pos_side and position.pos_side.lower() != "net":
            pos_side_label = {"long": "多头", "short": "空头"}.get(position.pos_side.lower(), position.pos_side)
            label = f"{label} [{pos_side_label}]"
        open_value_text = _format_position_open_value_approx_usdt(
            position, self._position_instruments, self._upl_usdt_prices, option_fills=option_fills,
        )
        has_order_book = position.inst_type in {"OPTION", "SWAP", "FUTURES"}
        option_premium_text = _format_position_option_open_premium(
            position, self._position_instruments, option_fills=option_fills,
        )
        break_even_price = _position_break_even_price(
            position,
            self._upl_usdt_prices,
            fee_rate=_break_even_taker_fee_rate(
                self._profile_snapshots.get(self._last_profile_name, {}),
                inst_type=position.inst_type,
            ),
            instrument=self._position_instruments.get(position.inst_id),
        )
        values = (
            _format_instrument_type(position.inst_type),
            _format_margin_mode(position.mgn_mode),
            _format_position_option_price_component(position, self._upl_usdt_prices, component="time_value"),
            _format_position_option_component_usdt(position, self._upl_usdt_prices, component="time_value"),
            _format_position_option_price_component(position, self._upl_usdt_prices, component="intrinsic_value"),
            _format_position_option_component_usdt(position, self._upl_usdt_prices, component="intrinsic_value"),
            _format_position_quote_price(position, self._position_instruments, self._position_tickers, side="bid") if has_order_book else "-",
            _format_position_quote_size(self._position_tickers.get(position.inst_id), side="bid") if position.inst_type == "OPTION" else "-",
            _format_position_quote_price_usdt(position, self._position_tickers, self._upl_usdt_prices, side="bid") if position.inst_type == "OPTION" else "-",
            _format_position_quote_price(position, self._position_instruments, self._position_tickers, side="ask") if position.inst_type == "OPTION" else "-",
            _format_position_quote_size(self._position_tickers.get(position.inst_id), side="ask") if has_order_book else "-",
            _format_position_quote_price_usdt(position, self._position_tickers, self._upl_usdt_prices, side="ask") if position.inst_type == "OPTION" else "-",
            _format_mark_price(position),
            _format_position_mark_price_usdt(position, self._upl_usdt_prices),
            _format_position_avg_price(position, self._position_instruments),
            _format_position_avg_price_usdt(position, self._upl_usdt_prices),
            open_value_text,
            option_premium_text,
            _format_optional_decimal_fixed(
                break_even_price,
                places=_position_break_even_display_places(
                    position,
                    self._position_instruments.get(position.inst_id),
                    break_even_price,
                ),
            ),
            _format_position_size(position, self._position_instruments),
            _format_position_contracts(position),
            _format_option_trade_side_display(position),
            _format_position_unrealized_pnl(position),
            _format_optional_usdt(_position_unrealized_pnl_usdt(position, self._upl_usdt_prices)),
            _format_trimmed_realized_pnl(position),
            _format_optional_usdt(_position_realized_pnl_usdt(position, self._upl_usdt_prices)),
            _format_estimated_close_fee(
                position,
                self._position_instruments.get(position.inst_id),
                self._position_tickers.get(position.inst_id),
                self._upl_usdt_prices,
                fee_rate=_break_even_taker_fee_rate(
                    self._profile_snapshots.get(self._last_profile_name, {}),
                    inst_type=position.inst_type,
                ),
            ),
            _format_position_market_value(position, self._position_instruments, self._upl_usdt_prices),
            _format_optional_decimal(position.liquidation_price),
            _position_margin_ratio_display(position),
            _format_optional_integer(position.initial_margin),
            _format_optional_integer(position.maintenance_margin),
            _format_optional_decimal_fixed(
                _position_delta_value(position, self._position_instruments), places=5
            ) if _position_delta_is_displayable(position) else "-",
            _format_optional_decimal_fixed(position.gamma, places=5),
            _format_optional_decimal_fixed(position.vega, places=5),
            _format_optional_decimal_fixed(position.theta, places=5),
            _format_optional_usdt_precise(_position_theta_usdt(position, self._upl_usdt_prices), places=2),
            self._current_note_summary(position),
        )
        item = self._make_tree_item(
            row_key=row_key,
            label=label,
            values=values,
            kind="position",
            payload_item=position,
            payload_metrics=None,
        )
        item.setFlags(item.flags() | Qt.ItemFlag.ItemIsUserCheckable)
        item.setCheckState(
            0,
            Qt.CheckState.Unchecked if row_key in self._unchecked_position_row_keys else Qt.CheckState.Checked,
        )
        for column_id, color in _position_display_foreground_colors(
            time_value_text=values[2],
            intrinsic_value_text=values[4],
            bid_price_text=values[6],
            ask_price_text=values[8],
            mark_price_text=values[10],
            avg_price_text=values[12],
            break_even_text=values[15],
            market_value_text=values[23],
            unrealized_pnl=position.unrealized_pnl,
        ).items():
            item.setForeground(_POSITION_TREE_COLUMN_INDEX[column_id], color)
        for column_id in _APPROX_USDT_COLUMN_IDS:
            item.setForeground(_POSITION_TREE_COLUMN_INDEX[column_id], QColor(_POSITION_APPROX_USDT_COLOR))
        _apply_position_pnl_colors(
            item,
            {
                "upl": position.unrealized_pnl,
                "upl_usdt": _position_unrealized_pnl_usdt(position, self._upl_usdt_prices),
                "realized": position.realized_pnl,
                "theta_usdt": _position_theta_usdt(position, self._upl_usdt_prices),
            },
        )
        if str(position.mgn_mode or "").strip().lower() == "cross":
            for index in range(0, self._position_tree.columnCount()):
                item.setBackground(index, QColor("#f4f8ff"))
        elif str(position.mgn_mode or "").strip().lower() == "isolated":
            for index in range(0, self._position_tree.columnCount()):
                item.setBackground(index, QColor("#fff4e5"))
        type_color = {"OPTION": "#edf5ef", "FUTURES": "#f3eff8", "SWAP": "#edf3fa"}.get(position.inst_type)
        if type_color:
            item.setBackground(0, QColor(type_color))
        return item

    def _restore_tree_selection(self, selected_key: str) -> None:
        target_item = None
        if selected_key:
            for item in self._iter_tree_items():
                data = item.data(0, Qt.ItemDataRole.UserRole)
                if data == selected_key:
                    target_item = item
                    break
        if target_item is None:
            target_item = self._position_tree.topLevelItem(0)
        if target_item is not None:
            self._position_tree.setCurrentItem(target_item)

    def _iter_tree_items(self) -> list[QTreeWidgetItem]:
        items: list[QTreeWidgetItem] = []

        def _walk(parent: QTreeWidgetItem) -> None:
            items.append(parent)
            for index in range(parent.childCount()):
                _walk(parent.child(index))

        for index in range(self._position_tree.topLevelItemCount()):
            _walk(self._position_tree.topLevelItem(index))
        return items

    def _group_tree_items(self) -> list[QTreeWidgetItem]:
        result: list[QTreeWidgetItem] = []
        for item in self._iter_tree_items():
            row_key = item.data(0, Qt.ItemDataRole.UserRole)
            payload = self._position_row_payloads.get(row_key) if isinstance(row_key, str) else None
            if isinstance(payload, dict) and payload.get("kind") == "group":
                result.append(item)
        return result

    def _all_group_rows_expanded(self) -> bool:
        group_items = self._group_tree_items()
        return bool(group_items) and all(item.isExpanded() for item in group_items)

    def _update_expand_toggle_button(self) -> None:
        if not hasattr(self, "_expand_toggle_button"):
            return
        self._expand_toggle_button.setText("折叠全部" if self._all_group_rows_expanded() else "展开全部")

    def _toggle_all_positions(self) -> None:
        if self._all_group_rows_expanded():
            self._collapse_all_positions()
            return
        self._expand_all_positions()

    def _copy_current_positions_screenshot_to_clipboard(self) -> None:
        target = getattr(self, "_positions_screenshot_target", None)
        if not isinstance(target, QWidget) or not target.isVisible():
            self._positions_hint.setText("当前没有可截图的持仓区域。")
            return
        screenshot = target.grab()
        if screenshot.isNull():
            self._positions_hint.setText("当前持仓截图失败，请稍后重试。")
            return
        clipboard = QApplication.clipboard()
        if clipboard is None:
            self._positions_hint.setText("系统剪贴板不可用，无法复制截图。")
            return
        clipboard.setPixmap(screenshot)
        self._positions_hint.setText("当前持仓截图已复制到剪贴板。")

    def _expand_all_positions(self) -> None:
        for item in self._group_tree_items():
            row_key = item.data(0, Qt.ItemDataRole.UserRole)
            if not isinstance(row_key, str):
                continue
            self._expanded_row_keys.add(row_key)
            item.setExpanded(True)
        self._update_expand_toggle_button()

    def _collapse_all_positions(self) -> None:
        for item in self._group_tree_items():
            row_key = item.data(0, Qt.ItemDataRole.UserRole)
            if not isinstance(row_key, str):
                continue
            self._expanded_row_keys.discard(row_key)
            item.setExpanded(False)
        self._update_expand_toggle_button()

    def _on_tree_item_expanded(self, item: QTreeWidgetItem) -> None:
        row_key = item.data(0, Qt.ItemDataRole.UserRole)
        if not isinstance(row_key, str):
            return
        payload = self._position_row_payloads.get(row_key)
        if isinstance(payload, dict) and payload.get("kind") == "group":
            self._expanded_row_keys.add(row_key)
            self._update_expand_toggle_button()

    def _on_tree_item_collapsed(self, item: QTreeWidgetItem) -> None:
        row_key = item.data(0, Qt.ItemDataRole.UserRole)
        if not isinstance(row_key, str):
            return
        self._expanded_row_keys.discard(row_key)
        self._update_expand_toggle_button()

    def _update_summary_text(self) -> None:
        total_count = len(self._raw_positions)
        visible_count = len(self._visible_positions)
        checked_count = len(self._checked_positions(self._raw_positions))
        parts = [
            f"API配置：{self._last_profile_name or '-'}",
            self._account_status.text(),
        ]
        if total_count:
            text = f"当前仓位（{total_count}）"
            if visible_count != total_count:
                text += f"，当前显示 {visible_count}"
            parts.append(text)
        else:
            parts.append("当前没有持仓")
        if total_count:
            parts.append(f"统计选中 {checked_count}/{total_count}")
        if self._show_checked_positions_only:
            parts.append("仅显示已勾选")
        keyword = self._keyword_edit.text().strip().upper()
        type_label = self._type_combo.currentText().strip()
        option_side_label = self._option_side_combo.currentText().strip()
        if keyword or type_label != "全部类型" or option_side_label != "全部方向":
            filters = [
                item
                for item in (
                    type_label if type_label != "全部类型" else "",
                    f"期权方向={option_side_label}" if option_side_label != "全部方向" else "",
                    keyword,
                )
                if item
            ]
            parts.append(f"筛选：{' | '.join(filters)}")
        self._summary_label.setText(" | ".join(part for part in parts if part))

    def _update_filter_shortcuts(self) -> None:
        position = self._selected_option_for_shortcut()
        contract, expiry_prefix = _option_search_shortcuts(position.inst_id if position else "")
        enabled = bool(contract)
        self._apply_contract_button.setEnabled(enabled)
        self._apply_expiry_button.setEnabled(enabled)
        if not enabled:
            self._filter_hint.setText("选中期权后，可一键带入合约或到期前缀。")
            return
        self._filter_hint.setText(f"已选期权：{contract} | 快捷筛选：合约={contract} | 到期前缀={expiry_prefix}")

    def apply_selected_option_to_position_search(self) -> None:
        position = self._selected_option_for_shortcut()
        contract, _expiry_prefix = _option_search_shortcuts(position.inst_id if position else "")
        if not contract:
            QMessageBox.information(self, "快捷筛选", "请先在当前持仓里选中一条期权合约。")
            return
        self._keyword_edit.setText(contract)

    def apply_selected_option_expiry_prefix_to_position_search(self) -> None:
        position = self._selected_option_for_shortcut()
        _contract, expiry_prefix = _option_search_shortcuts(position.inst_id if position else "")
        if not expiry_prefix:
            QMessageBox.information(self, "快捷筛选", "请先在当前持仓里选中一条期权合约。")
            return
        self._keyword_edit.setText(expiry_prefix)

    def apply_checked_positions_to_filter(self) -> None:
        checked_count = len(self._checked_positions(self._visible_positions))
        if checked_count <= 0:
            QMessageBox.information(self, "带入选中", "当前筛选结果中没有勾选的仓位。")
            return
        self._show_checked_positions_only = True
        self._render_positions_tree()

    def _open_option_analysis_from_checked_positions(self) -> None:
        positions = self._checked_positions(self._visible_positions)
        try:
            payload = build_option_position_import_payload(
                positions,
                instruments_by_inst_id=self._position_instruments,
                tickers_by_inst_id=self._position_tickers,
            )
        except ValueError as exc:
            QMessageBox.information(self, "导入期权分析", str(exc))
            return
        except Exception as exc:  # noqa: BLE001
            QMessageBox.critical(self, "导入期权分析失败", str(exc))
            return

        window = getattr(self, "_option_strategy_window", None)
        if window is not None and getattr(window, "_legs", None):
            answer = QMessageBox.question(
                self,
                "导入期权分析",
                "期权分析窗口中已有策略腿，导入会替换当前内容，是否继续？",
            )
            if answer != QMessageBox.StandardButton.Yes:
                return
        if window is None:
            window = OptionStrategyQtWindow(profile_name=self._last_profile_name or "")
            window.destroyed.connect(lambda *_args: setattr(self, "_option_strategy_window", None))
            self._option_strategy_window = window
        else:
            window.apply_workspace_profile(self._last_profile_name or "")
        window.load_roll_transfer_payload(payload)
        window.show()
        window.raise_()
        window.activateWindow()

    def _clear_filters(self) -> None:
        # 连续点击时只保留最后一次刷新，避免 QTreeWidget 被重复清空和重建。
        self._show_checked_positions_only = False
        self._unchecked_position_row_keys.clear()
        with QSignalBlocker(self._type_combo), QSignalBlocker(self._option_side_combo), QSignalBlocker(self._keyword_edit):
            self._type_combo.setCurrentIndex(0)
            self._option_side_combo.setCurrentIndex(0)
            self._keyword_edit.clear()
        self._schedule_positions_tree_render()

    def _schedule_positions_tree_render(self) -> None:
        self._positions_tree_render_timer.start(80)

    def _sync_order_watchlist(self) -> None:
        if self._order_feed is None:
            return
        # Current orders must include pending conditional/algo orders even when
        # they are not on the same contract set as the currently visible
        # positions (for example hedge or trigger orders on BTC-USDT-SWAP while
        # the position tree is filtered to option contracts).
        self._order_feed.set_watched_inst_ids(set())

    def _refresh_current_orders_table(self) -> None:
        if not hasattr(self, "_orders_table"):
            return
        selected_ord_id = ""
        current_row = self._orders_table.currentRow()
        if 0 <= current_row < len(self._visible_orders):
            selected_ord_id = self._visible_orders[current_row].ord_id
        self._orders_summary_label.setText(f"当前委托：{len(self._visible_orders)} 条")
        self._orders_table.setRowCount(len(self._visible_orders))
        for row, order in enumerate(self._visible_orders):
            values = (
                _format_okx_ms_timestamp(order.update_time or order.created_time),
                order.inst_id,
                _format_instrument_type(order.inst_type),
                _format_trade_order_state(order.state),
                _format_history_side(order.side or "-", order.pos_side or ""),
                _format_trade_order_type(order.ord_type),
                _format_trade_order_price(order.price, order.inst_id, order.inst_type or ""),
                self._format_current_order_size_with_coin(order, filled=False),
                self._format_current_order_size_with_coin(order, filled=True),
                _format_margin_mode(order.td_mode),
                order.client_order_id or "-",
            )
            for column, value in enumerate(values):
                item = QTableWidgetItem(str(value))
                if column not in {1, 10}:
                    item.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
                self._orders_table.setItem(row, column, item)
        target_row = -1
        if selected_ord_id:
            for index, order in enumerate(self._visible_orders):
                if order.ord_id == selected_ord_id:
                    target_row = index
                    break
        elif self._visible_orders:
            target_row = 0
        if target_row >= 0:
            self._orders_table.selectRow(target_row)
        else:
            self._orders_detail.setPlainText("这里会显示选中当前委托的详情。")
        self._refresh_current_order_detail()

    def _refresh_current_order_detail(self) -> None:
        if not hasattr(self, "_orders_table"):
            return
        row = self._orders_table.currentRow()
        if row < 0 or row >= len(self._visible_orders):
            self._orders_detail.setPlainText("这里会显示选中当前委托的详情。")
            return
        order = self._visible_orders[row]
        lines = [
            f"合约：{order.inst_id or '-'}",
            f"类型：{order.inst_type or '-'}",
            f"状态：{_format_trade_order_state(order.state)}",
            f"方向：{_format_history_side(order.side or '-', order.pos_side or '')}",
            f"交易模式：{order.td_mode or '-'}",
            f"委托类型：{order.ord_type or '-'}",
            f"委托价：{_format_trade_order_price(order.price, order.inst_id, order.inst_type or '')}",
            f"委托量：{self._format_current_order_size_with_coin(order, filled=False)}",
            f"已成交：{self._format_current_order_size_with_coin(order, filled=True)}",
            f"成交均价：{_format_trade_order_price(order.avg_price, order.inst_id, order.inst_type or '')}",
            f"更新时间：{_format_okx_ms_timestamp(order.update_time)}",
            f"创建时间：{_format_okx_ms_timestamp(order.created_time)}",
            f"reduceOnly：{'是' if order.reduce_only is True else '否' if order.reduce_only is False else '-'}",
            f"ordId：{order.ord_id or '-'}",
            f"clOrdId：{order.client_order_id or '-'}",
            "",
            "原始 WS 数据",
            json.dumps(order.raw, ensure_ascii=False, indent=2, sort_keys=True),
        ]
        self._orders_detail.setPlainText("\n".join(lines))

    def _refresh_position_history_detail(self) -> None:
        if not hasattr(self, "_position_history_table"):
            return
        row = self._position_history_table.currentRow()
        if row < 0 or row >= len(self._position_history_items):
            self._position_history_detail.setPlainText("这里会显示选中历史仓位的详情。")
            return
        item = self._position_history_items[row]
        self._position_history_detail.setPlainText(
            _build_position_history_detail_text(
                item,
                self._position_history_usdt_prices,
                self._position_history_instruments,
                note=self._position_history_note_text(item),
            )
        )

    def _refresh_detail(self) -> None:
        payload = self._selected_payload()
        if payload is None:
            self._detail_text.setPlainText("点击任一行查看持仓详情。")
            return
        if payload.get("kind") == "position":
            position = payload.get("item")
            if isinstance(position, OkxPosition):
                self._detail_text.setPlainText(
                    _build_position_detail_text(
                        position,
                        self._upl_usdt_prices,
                        self._position_instruments,
                        note=self._current_note_text(position),
                    )
                )
                return
        label = payload.get("label")
        positions = payload.get("item")
        metrics = payload.get("metrics")
        if isinstance(label, str) and isinstance(positions, list) and isinstance(metrics, dict):
            self._detail_text.setPlainText(
                _build_group_detail_text(
                    label,
                    positions,
                    metrics,
                    self._upl_usdt_prices,
                    self._position_instruments,
                )
            )
            return
        self._detail_text.setPlainText("点击任一行查看持仓详情。")

    def _show_account_overview(self) -> None:
        dialog = AccountOverviewDialog(summary_text=self._build_account_overview_summary_text(), parent=self)
        dialog.exec()

    def _build_account_overview_summary_text(self) -> str:
        raw_positions = list(self._raw_positions)
        visible_positions = list(self._visible_positions)
        option_fills = _load_option_opening_fills(self._last_profile_name, self._note_environment())
        format_btc_amount = lambda value: _format_optional_decimal_fixed(value, places=8) if isinstance(value, Decimal) else "-"
        position_metrics = _aggregate_position_metrics(
            raw_positions, self._upl_usdt_prices, self._position_instruments, option_fills=option_fills,
        )
        visible_metrics = _aggregate_position_metrics(visible_positions, self._upl_usdt_prices, self._position_instruments)
        type_counts = Counter(str(item.inst_type or "-").upper() or "-" for item in raw_positions)
        visible_type_counts = Counter(str(item.inst_type or "-").upper() or "-" for item in visible_positions)
        option_long = sum(1 for item in raw_positions if str(item.inst_type or "").upper() == "OPTION" and derive_position_direction(item) == "long")
        option_short = sum(1 for item in raw_positions if str(item.inst_type or "").upper() == "OPTION" and derive_position_direction(item) == "short")
        keyword = self._keyword_edit.text().strip()
        type_filter = self._type_combo.currentText().strip() or "全部类型"
        option_side_filter = self._option_side_combo.currentText().strip() or "全部方向"
        runtime = self._runtime
        environment = getattr(runtime, "environment", "") if runtime is not None else ""
        environment_label = "实盘 live" if str(environment).lower() == "live" else ("模拟 demo" if str(environment).lower() == "demo" else "-")

        lines = [
            "账户基础",
            f"当前 API：{self._last_profile_name or '-'}",
            f"环境：{environment_label}",
            f"持仓总数：{len(raw_positions)}",
            f"当前显示：{len(visible_positions)}",
            f"当前委托：{len(self._visible_orders)}",
            f"当前筛选：类型={type_filter} | 期权方向={option_side_filter} | 关键字={keyword or '-'}",
            "",
            "持仓结构",
            "全部持仓类型分布："
            + (" | ".join(f"{inst_type} {count}" for inst_type, count in sorted(type_counts.items())) if type_counts else "-"),
            "当前显示类型分布："
            + (" | ".join(f"{inst_type} {count}" for inst_type, count in sorted(visible_type_counts.items())) if visible_type_counts else "-"),
            f"期权方向：多头 {option_long} | 空头 {option_short}",
            "",
            "持仓汇总（全部）",
            f"浮盈亏：{_format_optional_decimal_fixed(position_metrics.get('upl') if isinstance(position_metrics.get('upl'), Decimal) else None, places=5, with_sign=True)}",
            f"浮盈≈USDT：{_format_optional_usdt(position_metrics.get('upl_usdt') if isinstance(position_metrics.get('upl_usdt'), Decimal) else None)}",
            f"已实现盈亏：{_format_optional_decimal_fixed(position_metrics.get('realized') if isinstance(position_metrics.get('realized'), Decimal) else None, places=5, with_sign=True)}",
            f"已实现≈USDT：{_format_optional_usdt(position_metrics.get('realized_usdt') if isinstance(position_metrics.get('realized_usdt'), Decimal) else None)}",
            f"开仓价值≈USDT：{_format_optional_approx_usdt(position_metrics.get('open_value_usdt') if isinstance(position_metrics.get('open_value_usdt'), Decimal) else None)}",
            f"市值≈USDT：{_format_optional_approx_usdt(position_metrics.get('market_value_usdt') if isinstance(position_metrics.get('market_value_usdt'), Decimal) else None)}",
            f"Delta(PA)：{_format_optional_decimal_fixed(position_metrics.get('delta') if isinstance(position_metrics.get('delta'), Decimal) else None, places=5)}",
            f"Gamma(PA)：{_format_optional_decimal_fixed(position_metrics.get('gamma') if isinstance(position_metrics.get('gamma'), Decimal) else None, places=5)}",
            f"Vega(PA)：{_format_optional_decimal_fixed(position_metrics.get('vega') if isinstance(position_metrics.get('vega'), Decimal) else None, places=5)}",
            f"Theta(PA)：{_format_optional_decimal_fixed(position_metrics.get('theta') if isinstance(position_metrics.get('theta'), Decimal) else None, places=5)}",
            f"Theta≈USDT：{_format_optional_usdt_precise(position_metrics.get('theta_usdt') if isinstance(position_metrics.get('theta_usdt'), Decimal) else None, places=2)}",
            f"初始保证金(IMR)：{_format_optional_integer(position_metrics.get('imr') if isinstance(position_metrics.get('imr'), Decimal) else None)}",
            f"维持保证金(MMR)：{_format_optional_integer(position_metrics.get('mmr') if isinstance(position_metrics.get('mmr'), Decimal) else None)}",
            "",
            "持仓汇总（当前显示）",
            f"浮盈亏：{_format_optional_decimal_fixed(visible_metrics.get('upl') if isinstance(visible_metrics.get('upl'), Decimal) else None, places=5, with_sign=True)}",
            f"浮盈≈USDT：{_format_optional_usdt(visible_metrics.get('upl_usdt') if isinstance(visible_metrics.get('upl_usdt'), Decimal) else None)}",
            f"已实现≈USDT：{_format_optional_usdt(visible_metrics.get('realized_usdt') if isinstance(visible_metrics.get('realized_usdt'), Decimal) else None)}",
            f"市值≈USDT：{_format_optional_approx_usdt(visible_metrics.get('market_value_usdt') if isinstance(visible_metrics.get('market_value_usdt'), Decimal) else None)}",
        ]

        if runtime is not None:
            try:
                overview = self._shared_client.get_account_overview(
                    runtime.credentials,
                    environment=runtime.environment,
                    prefer_cache=True,
                )
                config = self._shared_client.get_account_config(
                    runtime.credentials,
                    environment=runtime.environment,
                )
            except Exception as exc:
                lines.extend(
                    [
                        "",
                        "账户资产",
                        f"读取失败：{exc}",
                    ]
                )
                return "\n".join(lines)

            lines.extend(
                [
                    "",
                    "账户资产",
                    f"账户模式：{_format_account_level_text(getattr(config, 'account_level', None))}",
                    f"持仓模式：{_format_account_position_mode_text(getattr(config, 'position_mode', None))}",
                    f"Greeks 类型：{_format_greeks_type_text(getattr(config, 'greeks_type', None))}",
                    f"自动借币：{_format_bool_text(getattr(config, 'auto_loan', None))}",
                    f"总权益：{_format_optional_usdt_precise(getattr(overview, 'total_equity', None), places=2, with_sign=False)}",
                    f"总权益（约BTC）：{format_btc_amount(AccountPositionsHomeWidget._derive_total_equity_btc(getattr(overview, 'total_equity', None), getattr(overview, 'details', ()) ))} BTC",
                    f"调整后权益：{_format_optional_usdt_precise(getattr(overview, 'adjusted_equity', None), places=2, with_sign=False)}",
                    f"可用权益：{_format_optional_usdt_precise(getattr(overview, 'available_equity', None), places=2, with_sign=False)}",
                    f"未实现盈亏：{_format_optional_usdt_precise(getattr(overview, 'unrealized_pnl', None), places=2)}",
                    f"初始保证金(IMR)：{_format_optional_usdt_precise(getattr(overview, 'initial_margin', None), places=2, with_sign=False)}",
                    f"维持保证金(MMR)：{_format_optional_usdt_precise(getattr(overview, 'maintenance_margin', None), places=2, with_sign=False)}",
                    f"订单冻结：{_format_optional_usdt_precise(getattr(overview, 'order_frozen', None), places=2, with_sign=False)}",
                    f"总名义价值(USD)：{_format_optional_usdt_precise(getattr(overview, 'notional_usd', None), places=2, with_sign=False)}",
                ]
            )

            assets = [
                asset
                for asset in getattr(overview, "details", ())
                if (asset.equity_usd is not None and asset.equity_usd != 0)
                or (asset.equity is not None and asset.equity != 0)
                or (asset.available_balance is not None and asset.available_balance != 0)
            ]
            if assets:
                lines.extend(["", f"资产明细 Top {min(len(assets), 12)}"])
                for index, asset in enumerate(assets[:12], start=1):
                    lines.append(
                        f"{index:02d}. {asset.ccy or '-'}"
                        f" | 权益={format_btc_amount(asset.equity)}"
                        f" | 可用={format_btc_amount(asset.available_balance)}"
                        f" | 可用权益={format_btc_amount(asset.available_equity)}"
                        f" | 折合USD={_format_optional_usdt_precise(asset.equity_usd, places=2, with_sign=False)}"
                        f" | 未实现={_format_optional_decimal_fixed(asset.unrealized_pnl, places=6, with_sign=True) if isinstance(asset.unrealized_pnl, Decimal) else '-'}"
                        f" | 负债={format_btc_amount(asset.liability)}"
                    )

        return "\n".join(lines)

    def _toggle_detail_panel(self) -> None:
        visible = not self._detail_panel.isHidden()
        self._detail_panel.setVisible(not visible)
        self._update_panel_toggle_buttons()

    def _toggle_history_panel(self) -> None:
        visible = not self._history_panel.isHidden()
        self._history_panel.setVisible(not visible)
        self._update_panel_toggle_buttons()

    def _update_panel_toggle_buttons(self) -> None:
        if hasattr(self, "_detail_toggle_button") and hasattr(self, "_detail_panel"):
            self._detail_toggle_button.setText("折叠持仓详情" if not self._detail_panel.isHidden() else "展开持仓详情")
        if hasattr(self, "_history_toggle_button") and hasattr(self, "_history_panel"):
            self._history_toggle_button.setText("折叠历史区域" if not self._history_panel.isHidden() else "展开历史区域")

    def _show_not_ready_action(self) -> None:
        sender = self.sender()
        text = "-"
        if isinstance(sender, QPushButton):
            text = sender.text().strip() or "-"
        route = "placeholder"
        if text == "????":
            route = "cancel_selected_current_order"
        try:
            append_log_line(f"[qt_positions] click_entry | action={text} | route={route}")
        except Exception:
            pass
        if isinstance(sender, QPushButton) and text == "????":
            self._cancel_selected_current_order()
            return
        QMessageBox.information(self, "迁移", "这个入口已经预留到主页上，下一步会按旧页面逻辑继续接入。")

    def _apply_filters(self, *_args: object) -> None:
        self._show_checked_positions_only = False
        self._render_positions_tree()

    def _on_profile_changed(self, *_args: object) -> None:
        if (
            self._profile_switch_guard
            or not self._profile_change_ready
            or getattr(self, "_profile_switch_in_progress", False)
        ):
            return
        target = self._current_profile_name()
        if not target or target == self._last_profile_name:
            return
        self._profile_change_serial += 1
        serial = self._profile_change_serial
        self._set_profile_switch_in_progress(True)
        _debug_log(f"[profile_switch] request | target={target} | serial={serial}")
        QTimer.singleShot(0, lambda target=target, serial=serial: self._dispatch_profile_change(target, serial))

    def _dispatch_profile_change(self, target: str, serial: int) -> None:
        if serial != self._profile_change_serial:
            return
        if QApplication.activePopupWidget() is not None:
            QTimer.singleShot(0, lambda target=target, serial=serial: self._dispatch_profile_change(target, serial))
            return
        self._apply_profile_change(target, serial)

    def _apply_profile_change(self, target: str, serial: int) -> None:
        if serial != self._profile_change_serial:
            self._clear_profile_switch_request()
            return
        if self._profile_switch_guard:
            self._clear_profile_switch_request()
            return
        current = self._current_profile_name()
        if not target or current != target or target == self._last_profile_name:
            self._clear_profile_switch_request()
            return
        if profile_requires_password(target, self._profile_snapshots) and target not in self._unlocked_profiles:
            self._prompt_profile_unlock(target, serial)
            return
        runtime = load_runtime(target)
        if runtime is None:
            QMessageBox.warning(self, "切换失败", f"API 配置 {target} 不可用，请检查凭证。")
            self._restore_previous_profile_selection()
            self._clear_profile_switch_request()
            return
        _debug_log(f"[profile_switch] apply | target={target} | serial={serial}")
        self._begin_profile_switch_restart(target, runtime, serial)

    def _prompt_profile_unlock(self, target: str, serial: int) -> None:
        if serial != self._profile_change_serial:
            return
        existing = self._profile_unlock_dialog
        if existing is not None:
            existing.close()
            existing.deleteLater()
            self._profile_unlock_dialog = None

        dialog = QDialog(self)
        dialog.setModal(True)
        dialog.setWindowTitle("输入 API 切换密码")
        layout = QVBoxLayout(dialog)
        layout.setContentsMargins(16, 16, 16, 16)
        layout.setSpacing(10)

        prompt = QLabel(f"API 配置 {target} 已设置切换密码，请输入密码后继续。", dialog)
        prompt.setWordWrap(True)
        layout.addWidget(prompt)

        password_edit = QLineEdit(dialog)
        password_edit.setEchoMode(QLineEdit.EchoMode.Password)
        password_edit.setPlaceholderText("切换密码")
        layout.addWidget(password_edit)

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel,
            parent=dialog,
        )
        buttons.button(QDialogButtonBox.StandardButton.Ok).setText("确定")
        buttons.button(QDialogButtonBox.StandardButton.Cancel).setText("取消")
        buttons.accepted.connect(dialog.accept)
        buttons.rejected.connect(dialog.reject)
        layout.addWidget(buttons)

        def _finish(result_code: int) -> None:
            if self._profile_unlock_dialog is dialog:
                self._profile_unlock_dialog = None
            password = password_edit.text()
            dialog.deleteLater()
            if serial != self._profile_change_serial:
                self._clear_profile_switch_request()
                return
            if self._current_profile_name() != target:
                self._clear_profile_switch_request()
                return
            if result_code != int(QDialog.DialogCode.Accepted):
                self._restore_previous_profile_selection()
                self._clear_profile_switch_request()
                return
            if verify_profile_switch_password(self._profile_snapshots.get(target, {}), password):
                self._unlocked_profiles.add(target)
                QTimer.singleShot(0, lambda target=target, serial=serial: self._apply_profile_change(target, serial))
                return
            QMessageBox.warning(self, "密码错误", f"API 配置 {target} 的切换密码不正确。")
            self._restore_previous_profile_selection()
            self._clear_profile_switch_request()

        dialog.finished.connect(_finish)
        self._profile_unlock_dialog = dialog
        QTimer.singleShot(0, password_edit.setFocus)
        dialog.open()

    def _restore_previous_profile_selection(self) -> None:
        self._profile_switch_guard = True
        with QSignalBlocker(self._profile_combo):
            previous_index = self._profile_combo.findText(self._last_profile_name)
            self._profile_combo.setCurrentIndex(previous_index if previous_index >= 0 else 0)
        self._profile_switch_guard = False

    def _on_position_selected(self) -> None:
        self._update_filter_shortcuts()
        self._refresh_detail()

    @Slot(QTreeWidgetItem, int)
    def _on_position_tree_item_changed(self, item: QTreeWidgetItem, column: int) -> None:
        if column != 0 or self._position_tree_building:
            return
        position = self._position_for_tree_item(item)
        if position is None:
            return
        row_key = _position_tree_row_id(position)
        if item.checkState(0) == Qt.CheckState.Checked:
            self._unchecked_position_row_keys.discard(row_key)
        else:
            self._unchecked_position_row_keys.add(row_key)
        # 勾选状态只暂存；点击“带入选中”后再统一重建表格和统计，
        # 避免连续点击时在 Qt 的 itemChanged 回调里重复刷新树控件。

    def _position_for_tree_item(self, item: QTreeWidgetItem | None) -> OkxPosition | None:
        if item is None:
            return None
        row_key = item.data(0, Qt.ItemDataRole.UserRole)
        if not isinstance(row_key, str):
            return None
        payload = self._position_row_payloads.get(row_key)
        if not isinstance(payload, dict) or payload.get("kind") != "position":
            return None
        position = payload.get("item")
        return position if isinstance(position, OkxPosition) else None

    @Slot(QTreeWidgetItem, int)
    def _on_position_tree_clicked(self, item: QTreeWidgetItem, column: int) -> None:
        if column != 0:
            return
        position = self._position_for_tree_item(item)
        if position is None:
            return
        self._open_position_kline(position)

    def _open_position_kline(
        self,
        position: OkxPosition,
        *,
        time_markers: tuple[tuple[str, int], ...] = (),
        position_price_markers: tuple[PositionPriceMarker, ...] | None = None,
    ) -> None:
        if self._instrument_kline_dialog is None:
            self._instrument_kline_dialog = InstrumentKlineDialog(
                initial_bar=self._position_kline_last_bar,
                initial_width=self._position_kline_window_width,
                initial_height=self._position_kline_window_height,
                prefs_changed=self._on_position_kline_prefs_changed,
                linked_requested=self._open_option_linked_kline,
                parent=self,
            )
        if not time_markers:
            time_markers = _current_position_kline_time_markers(position, self._position_history_items)
        underlying_usdt_price: Decimal | None = None
        underlying_usdt_basis = ""
        option_entry_price: Decimal | None = None
        if position.inst_type == "OPTION":
            underlying = position.inst_id.split("-", 1)[0].strip().upper()
            candidate = self._upl_usdt_prices.get(underlying)
            if not isinstance(candidate, Decimal) or candidate <= 0:
                raw = position.raw if isinstance(position.raw, dict) else {}
                for key in ("idxPx", "indexPx", "underlyingPx", "ulyPx"):
                    try:
                        fallback = Decimal(str(raw.get(key, "")).strip())
                    except Exception:
                        continue
                    if fallback > 0:
                        candidate = fallback
                        break
            if isinstance(candidate, Decimal) and candidate > 0:
                underlying_usdt_price = candidate
                underlying_usdt_basis = f"{underlying}-USDT {candidate}（打开图时）"
            if isinstance(position.avg_price, Decimal) and position.avg_price > 0:
                option_entry_price = position.avg_price
        if position_price_markers is None:
            marker_usdt_prices = dict(self._upl_usdt_prices)
            if underlying_usdt_price is not None:
                marker_usdt_prices[position.inst_id.split("-", 1)[0].strip().upper()] = underlying_usdt_price
            position_price_markers = _current_position_kline_price_markers(
                position,
                usdt_prices=marker_usdt_prices,
                instrument=self._position_instruments.get(position.inst_id),
            )
        self._instrument_kline_dialog.show_instrument(
            inst_id=position.inst_id,
            inst_type=position.inst_type,
            underlying_usdt_price=underlying_usdt_price,
            underlying_usdt_basis=underlying_usdt_basis,
            option_entry_price=option_entry_price,
            time_markers=time_markers,
            position_price_markers=position_price_markers,
        )

    def _open_option_linked_kline(self, inst_id: str) -> None:
        normalized_id = str(inst_id or "").strip().upper()
        instrument = self._position_instruments.get(normalized_id) or self._position_history_instruments.get(normalized_id)
        if instrument is None:
            try:
                instrument = self._shared_client.get_instrument(normalized_id)
            except Exception as exc:  # noqa: BLE001
                QMessageBox.critical(self, "切换联动 K 线", f"读取期权合约信息失败：{exc}")
                return
        if str(getattr(instrument, "inst_type", "") or "").strip().upper() != "OPTION":
            QMessageBox.information(self, "切换联动 K 线", "只有期权合约可以切换到期权联动 K 线。")
            return
        from roll_terminal_qt.option_strategy_window import OptionChainLinkedChartDialog

        dialog = getattr(self, "_option_chain_linked_chart_dialog", None)
        if dialog is None:
            dialog = OptionChainLinkedChartDialog(
                client=self._shared_client,
                profile_name=self._last_profile_name or "",
                parent=self,
            )
            dialog.destroyed.connect(lambda *_args: setattr(self, "_option_chain_linked_chart_dialog", None))
            self._option_chain_linked_chart_dialog = dialog
        else:
            dialog.apply_workspace_profile(self._last_profile_name or "")
        dialog.show_single_option(instrument=instrument, bar=self._position_kline_last_bar)

    @Slot(int, int)
    def _on_position_history_table_clicked(self, row: int, column: int) -> None:
        # The leading checkbox moves the contract column to index 4.
        if column != 4:
            return
        item = self._position_history_item_for_table_row(row)
        if item is None:
            return
        if not item.inst_id or not item.inst_type:
            return
        self._open_position_history_kline(item)

    def _open_position_history_kline(self, item: OkxPositionHistoryItem) -> None:
        self._open_position_kline(
            SimpleNamespace(
                inst_id=item.inst_id,
                inst_type=item.inst_type,
                avg_price=item.open_avg_price,
                pos_side=getattr(item, "pos_side", None),
                direction=getattr(item, "direction", None),
                raw=item.raw,
            ),
            time_markers=_position_history_kline_time_markers(item),
            position_price_markers=_position_history_kline_price_markers(
                item,
                usdt_prices=getattr(self, "_position_history_usdt_prices", {}),
                instrument=getattr(self, "_position_history_instruments", {}).get(item.inst_id),
            ),
        )

    def _on_position_kline_prefs_changed(self, bar: str, width: int, height: int) -> None:
        self._position_kline_last_bar = bar if bar in {item_bar for _text, item_bar in POSITION_KLINE_BAR_OPTIONS} else "1H"
        self._position_kline_window_width = max(int(width), 320)
        self._position_kline_window_height = max(int(height), 240)
        self._schedule_positions_view_prefs_save()

    @Slot(str)
    def _set_account_status(self, text: str) -> None:
        self._account_status.setText(text)
        self._update_summary_text()

    @Slot(str)
    def _set_order_status(self, text: str) -> None:
        self._order_status.setText(text)

    @Slot(str)
    def _set_position_history_status(self, text: str) -> None:
        if hasattr(self, "_position_history_summary_label"):
            self._position_history_summary_label.setText(text)

    @Slot(object)
    def _apply_positions_summary(self, _positions: object) -> None:
        self._status_badge.setText("正常")

    @Slot(object)
    def _apply_positions_payload(self, payload: object) -> None:
        if not isinstance(payload, dict):
            return
        positions = payload.get("positions")
        next_positions = list(positions) if isinstance(positions, list) else []
        instruments = payload.get("position_instruments")
        tickers = payload.get("position_tickers")
        prices = payload.get("upl_usdt_prices")
        next_instruments = dict(instruments) if isinstance(instruments, dict) else {}
        next_tickers = dict(tickers) if isinstance(tickers, dict) else {}
        next_prices = dict(prices) if isinstance(prices, dict) else {}
        next_account = payload.get("account_overview")
        account_changed = next_account is not None and next_account != getattr(self, "_account_overview", None)
        positions_changed = next_positions != self._raw_positions
        if (
            not positions_changed
            and next_instruments == self._position_instruments
            and next_tickers == self._position_tickers
            and next_prices == self._upl_usdt_prices
            and not account_changed
        ):
            return
        self._raw_positions = next_positions
        active_position_keys = {_position_tree_row_id(item) for item in self._raw_positions}
        self._unchecked_position_row_keys.intersection_update(active_position_keys)
        self._position_instruments = next_instruments
        self._position_tickers = next_tickers
        self._upl_usdt_prices = next_prices
        if next_account is not None:
            self._account_overview = next_account
            if hasattr(self, "_render_account_equity"):
                self._render_account_equity()
        elif positions_changed and hasattr(self, "_render_account_equity"):
            self._render_account_equity()
        if self._last_profile_name and positions_changed:
            notes_changed = _reconcile_current_position_note_records(
                self._current_notes,
                profile_name=self._last_profile_name,
                environment=self._note_environment(),
                positions=self._raw_positions,
                now_ms=int(time.time() * 1000),
            )
            if notes_changed:
                self._save_position_notes()
        self._render_positions_tree()

    @Slot(object)
    def _apply_orders(self, orders: object) -> None:
        self._orders = list(orders) if isinstance(orders, list) else []
        self._visible_orders = list(self._orders)
        with measure_ui_step("orders_apply", rows=len(self._orders)):
            self._refresh_current_orders_table()

    @Slot(object)
    def _apply_realtime_snapshot(self, snapshot: object) -> None:
        if not isinstance(snapshot, AccountRealtimeSnapshot):
            return
        runtime = self._runtime
        if runtime is None:
            return
        if snapshot.profile_name != self._last_profile_name:
            return
        if snapshot.environment != str(getattr(runtime, "environment", "") or ""):
            return
        if snapshot.account is not None:
            self._account_overview = snapshot.account
            if hasattr(self, "_render_account_equity"):
                self._render_account_equity()
        latest_positions = list(snapshot.positions)
        market_changed = any(
            incoming and incoming != getattr(self, attr, {})
            for incoming, attr in (
                (snapshot.position_instruments, "_position_instruments"),
                (snapshot.position_tickers, "_position_tickers"),
                (snapshot.upl_usdt_prices, "_upl_usdt_prices"),
            )
        )
        if latest_positions != self._raw_positions or market_changed:
            instruments = snapshot.position_instruments or self._position_instruments
            tickers = snapshot.position_tickers or self._position_tickers
            prices = snapshot.upl_usdt_prices or self._upl_usdt_prices
            self._apply_positions_payload(
                {
                    "positions": latest_positions,
                    "position_instruments": dict(instruments),
                    "position_tickers": dict(tickers),
                    "upl_usdt_prices": dict(prices),
                }
            )
            self._apply_positions_summary(latest_positions)
        if snapshot.source == "rest":
            self._set_account_status(f"现有持仓已检查：{len(latest_positions)} 条")
        self._apply_orders(list(snapshot.orders))
        if snapshot.source == "rest":
            self._set_order_status(f"当前委托已同步：{len(snapshot.orders)} 条")
            self._start_deferred_history_sync()

    @Slot(str)
    def _set_realtime_status(self, text: str) -> None:
        self._set_account_status(text)
        self._set_order_status(text)
        if self._history_sync_waiting_for_realtime and "REST" in text and "失败" in text:
            # A failed urgent check must not leave lower-priority history work
            # blocked forever; the failure is already visible in the status.
            self._start_deferred_history_sync()

    @Slot(object)
    def _apply_position_history_payload(self, payload: object) -> None:
        if not isinstance(payload, dict):
            return
        items = payload.get("items")
        instruments = payload.get("instruments")
        usdt_prices = payload.get("usdt_prices")
        self._position_history_items = list(items) if isinstance(items, list) else []
        self._position_history_instruments = dict(instruments) if isinstance(instruments, dict) else {}
        self._position_history_usdt_prices = dict(usdt_prices) if isinstance(usdt_prices, dict) else {}
        self._position_history_last_sync_text = time.strftime("%H:%M:%S")
        self._render_position_history_table()

    def _build_history_tabs_v2(self) -> QWidget:
        self._history_panel = QFrame()
        self._history_panel.setObjectName("Panel")
        layout = QVBoxLayout(self._history_panel)
        layout.setContentsMargins(10, 10, 10, 10)
        layout.setSpacing(8)

        self._tabs = QTabWidget()
        self._tabs.addTab(self._build_current_orders_tab_v2(), "当前委托")
        self._tabs.addTab(
            self._build_placeholder_tab("动态止盈接管", "动态止盈接管页保留在这里，后续继续按旧版完整迁移。"),
            "动态止盈接管",
        )
        self._tabs.addTab(self._build_order_history_tab(), "历史委托")
        self._tabs.addTab(self._build_fill_history_tab(), "历史成交")
        self._tabs.addTab(self._build_position_history_tab_v2(), "历史仓位")
        layout.addWidget(self._tabs, 1)
        return self._history_panel

    def _build_current_orders_tab_v2(self) -> QWidget:
        tab = QWidget()
        layout = QVBoxLayout(tab)
        layout.setContentsMargins(8, 8, 8, 8)
        layout.setSpacing(8)

        top = QHBoxLayout()
        self._orders_summary_label = QLabel("当前委托尚未读取。")
        self._orders_summary_label.setObjectName("Subtle")
        self._orders_summary_label.setWordWrap(True)
        top.addWidget(self._orders_summary_label, 1)
        self._current_orders_refresh_label = QLabel()
        self._current_orders_refresh_label.setWordWrap(True)
        self._current_orders_refresh_label.hide()
        top.addWidget(self._current_orders_refresh_label)
        for text, handler in (
            ("刷新", self._refresh_current_orders),
            ("带入合约", self.apply_selected_option_to_current_order_search),
            ("带入到期前缀", self.apply_selected_option_expiry_prefix_to_current_order_search),
            ("从选中条件单接管动态止盈", self._show_not_ready_action),
            ("修改委托/止盈止损", self._amend_selected_current_order),
            ("撤单选中", self._cancel_selected_current_order),
            ("批量撤当前筛选", self._show_not_ready_action),
        ):
            button = QPushButton(text)
            button.clicked.connect(handler)
            top.addWidget(button)
        layout.addLayout(top)

        from roll_terminal_qt.order_actions import OrderActions
        self._order_actions = OrderActions(self, self._order_action_runtime, self._selected_current_order,
            lambda: self._shared_order_store.request_refresh(runtime=self._runtime,
                profile_name=self._last_profile_name, include_history=False),
            lambda item: self.chase_context_provider(item) if callable(getattr(self, "chase_context_provider", None)) else {})
        actions = QHBoxLayout()
        self._order_actions.add_chase_controls(actions)
        actions.addStretch(1)
        layout.addLayout(actions)

        filter_row = QGridLayout()
        filter_row.setHorizontalSpacing(8)
        filter_row.setVerticalSpacing(8)
        self._pending_type_combo = QComboBox()
        self._pending_source_combo = QComboBox()
        self._pending_state_combo = QComboBox()
        for label, value in ACCOUNT_RECORD_TYPE_OPTIONS:
            self._pending_type_combo.addItem(label, value)
        for label, value in ORDER_SOURCE_FILTER_OPTIONS:
            self._pending_source_combo.addItem(label, value)
        for label, value in ORDER_STATE_FILTER_OPTIONS:
            self._pending_state_combo.addItem(label, value)
        self._pending_asset_edit = QLineEdit()
        self._pending_expiry_edit = QLineEdit()
        self._pending_keyword_edit = QLineEdit()
        for widget in (
            self._pending_type_combo,
            self._pending_source_combo,
            self._pending_state_combo,
            self._pending_asset_edit,
            self._pending_expiry_edit,
            self._pending_keyword_edit,
        ):
            if isinstance(widget, QComboBox):
                widget.currentIndexChanged.connect(self._refresh_current_orders_table)
            else:
                widget.textChanged.connect(self._refresh_current_orders_table)
        apply_button = QPushButton("应用筛选")
        apply_button.clicked.connect(self._refresh_current_orders_table)
        clear_button = QPushButton("清空筛选")
        clear_button.clicked.connect(self._clear_pending_order_filters)
        filter_row.addWidget(QLabel("类型"), 0, 0)
        filter_row.addWidget(self._pending_type_combo, 0, 1)
        filter_row.addWidget(QLabel("来源"), 0, 2)
        filter_row.addWidget(self._pending_source_combo, 0, 3)
        filter_row.addWidget(QLabel("状态"), 0, 4)
        filter_row.addWidget(self._pending_state_combo, 0, 5)
        filter_row.addWidget(QLabel("标的"), 0, 6)
        filter_row.addWidget(self._pending_asset_edit, 0, 7)
        filter_row.addWidget(QLabel("到期前缀"), 0, 8)
        filter_row.addWidget(self._pending_expiry_edit, 0, 9)
        filter_row.addWidget(QLabel("搜索"), 0, 10)
        filter_row.addWidget(self._pending_keyword_edit, 0, 11)
        filter_row.addWidget(apply_button, 0, 12)
        filter_row.addWidget(clear_button, 0, 13)
        layout.addLayout(filter_row)

        self._orders_table = self._build_history_table(
            ("时间", "来源", "类型", "合约", "状态", "方向", "委托类型", "委托价", "委托量（币/张）", "已成交（币/张）", "手续费", "止盈止损", "订单ID", "clOrdId"),
            stretch_columns={3, 11, 13},
        )
        self._orders_table.setColumnWidth(8, 200)
        self._orders_table.setColumnWidth(9, 200)
        layout.addWidget(self._orders_table, 1)
        return tab

    def _build_order_history_tab(self) -> QWidget:
        tab = QWidget()
        layout = QVBoxLayout(tab)
        layout.setContentsMargins(8, 8, 8, 8)
        layout.setSpacing(8)

        top = QHBoxLayout()
        self._order_history_summary_label = QLabel("历史委托尚未读取。")
        self._order_history_summary_label.setObjectName("Subtle")
        top.addWidget(self._order_history_summary_label, 1)
        contract_button = QPushButton("带入合约")
        contract_button.clicked.connect(self.apply_selected_option_to_order_history_search)
        top.addWidget(contract_button)
        expiry_button = QPushButton("带入到期前缀")
        expiry_button.clicked.connect(self.apply_selected_option_expiry_prefix_to_order_history_search)
        top.addWidget(expiry_button)
        layout.addLayout(top)

        filter_row = QGridLayout()
        filter_row.setHorizontalSpacing(8)
        filter_row.setVerticalSpacing(8)
        self._order_history_type_combo = QComboBox()
        self._order_history_source_combo = QComboBox()
        self._order_history_state_combo = QComboBox()
        for label, value in ACCOUNT_RECORD_TYPE_OPTIONS:
            self._order_history_type_combo.addItem(label, value)
        for label, value in ORDER_SOURCE_FILTER_OPTIONS:
            self._order_history_source_combo.addItem(label, value)
        for label, value in ORDER_STATE_FILTER_OPTIONS:
            self._order_history_state_combo.addItem(label, value)
        self._order_history_asset_edit = QLineEdit()
        self._order_history_expiry_edit = QLineEdit()
        self._order_history_keyword_edit = QLineEdit()
        for widget in (
            self._order_history_type_combo,
            self._order_history_source_combo,
            self._order_history_state_combo,
            self._order_history_asset_edit,
            self._order_history_expiry_edit,
            self._order_history_keyword_edit,
        ):
            if isinstance(widget, QComboBox):
                widget.currentIndexChanged.connect(self._refresh_order_history_table)
            else:
                widget.textChanged.connect(self._refresh_order_history_table)
        order_apply = QPushButton("应用筛选")
        order_apply.clicked.connect(self._refresh_order_history_table)
        order_clear = QPushButton("清空筛选")
        order_clear.clicked.connect(self._clear_order_history_filters)
        filter_row.addWidget(QLabel("类型"), 0, 0)
        filter_row.addWidget(self._order_history_type_combo, 0, 1)
        filter_row.addWidget(QLabel("来源"), 0, 2)
        filter_row.addWidget(self._order_history_source_combo, 0, 3)
        filter_row.addWidget(QLabel("状态"), 0, 4)
        filter_row.addWidget(self._order_history_state_combo, 0, 5)
        filter_row.addWidget(QLabel("标的"), 0, 6)
        filter_row.addWidget(self._order_history_asset_edit, 0, 7)
        filter_row.addWidget(QLabel("到期前缀"), 0, 8)
        filter_row.addWidget(self._order_history_expiry_edit, 0, 9)
        filter_row.addWidget(QLabel("搜索"), 0, 10)
        filter_row.addWidget(self._order_history_keyword_edit, 0, 11)
        filter_row.addWidget(order_apply, 0, 12)
        filter_row.addWidget(order_clear, 0, 13)
        layout.addLayout(filter_row)

        self._order_history_table = self._build_history_table(
            ("时间", "来源", "类型", "合约", "状态", "方向", "委托类型", "委托价", "委托量（币/张）", "已成交（币/张）", "手续费", "止盈止损", "订单ID", "clOrdId"),
            stretch_columns={3, 11, 13},
        )
        layout.addWidget(self._order_history_table, 1)
        return tab

    def _build_fill_history_tab(self) -> QWidget:
        tab = QWidget()
        layout = QVBoxLayout(tab)
        layout.setContentsMargins(8, 8, 8, 8)
        layout.setSpacing(8)

        top = QHBoxLayout()
        self._fill_history_summary_label = QLabel("历史成交尚未读取。")
        self._fill_history_summary_label.setObjectName("Subtle")
        top.addWidget(self._fill_history_summary_label, 1)
        more_button = QPushButton("本地显示更多100条")
        more_button.clicked.connect(self._expand_fill_history_limit)
        top.addWidget(more_button)
        layout.addLayout(top)

        filter_row = QGridLayout()
        filter_row.setHorizontalSpacing(8)
        filter_row.setVerticalSpacing(8)
        self._fill_history_type_combo = QComboBox()
        self._fill_history_side_combo = QComboBox()
        for label, value in ACCOUNT_RECORD_TYPE_OPTIONS:
            self._fill_history_type_combo.addItem(label, value)
        for label, value in HISTORY_FILL_SIDE_FILTER_OPTIONS:
            self._fill_history_side_combo.addItem(label, value)
        self._fill_history_asset_edit = QLineEdit()
        self._fill_history_expiry_edit = QLineEdit()
        self._fill_history_keyword_edit = QLineEdit()
        for widget in (
            self._fill_history_type_combo,
            self._fill_history_side_combo,
            self._fill_history_asset_edit,
            self._fill_history_expiry_edit,
            self._fill_history_keyword_edit,
        ):
            if isinstance(widget, QComboBox):
                widget.currentIndexChanged.connect(self._refresh_fill_history_table)
            else:
                widget.textChanged.connect(self._refresh_fill_history_table)
        fill_apply = QPushButton("应用筛选")
        fill_apply.clicked.connect(self._refresh_fill_history_table)
        fill_clear = QPushButton("清空筛选")
        fill_clear.clicked.connect(self._clear_fill_history_filters)
        fill_contract = QPushButton("带入合约")
        fill_contract.clicked.connect(self.apply_selected_option_to_fill_history_search)
        fill_expiry = QPushButton("带入到期前缀")
        fill_expiry.clicked.connect(self.apply_selected_option_expiry_prefix_to_fill_history_search)
        filter_row.addWidget(QLabel("类型"), 0, 0)
        filter_row.addWidget(self._fill_history_type_combo, 0, 1)
        filter_row.addWidget(QLabel("方向"), 0, 2)
        filter_row.addWidget(self._fill_history_side_combo, 0, 3)
        filter_row.addWidget(QLabel("标的"), 0, 4)
        filter_row.addWidget(self._fill_history_asset_edit, 0, 5)
        filter_row.addWidget(QLabel("到期前缀"), 0, 6)
        filter_row.addWidget(self._fill_history_expiry_edit, 0, 7)
        filter_row.addWidget(QLabel("搜索"), 0, 8)
        filter_row.addWidget(self._fill_history_keyword_edit, 0, 9)
        filter_row.addWidget(fill_contract, 0, 10)
        filter_row.addWidget(fill_expiry, 0, 11)
        filter_row.addWidget(fill_apply, 0, 12)
        filter_row.addWidget(fill_clear, 0, 13)
        layout.addLayout(filter_row)

        self._fill_history_table = self._build_history_table(
            ("时间", "类型", "合约", "方向", "成交价", "成交量（币/张）", "手续费", "已实现盈亏", "成交类型"),
            stretch_columns={2},
        )
        layout.addWidget(self._fill_history_table, 1)
        return tab

    def _build_position_history_tab_v2(self) -> QWidget:
        tab = QWidget()
        layout = QVBoxLayout(tab)
        layout.setContentsMargins(8, 8, 8, 8)
        layout.setSpacing(8)

        top = QHBoxLayout()
        self._position_history_summary_label = QLabel("历史仓位尚未读取。")
        self._position_history_summary_label.setObjectName("Subtle")
        self._position_history_summary_label.setWordWrap(True)
        top.addWidget(self._position_history_summary_label, 1)
        more_button = QPushButton("本地显示更多100条")
        more_button.clicked.connect(self._expand_position_history_limit)
        top.addWidget(more_button)
        select_visible_button = QPushButton("全选当前筛选")
        select_visible_button.setToolTip("勾选当前筛选结果中的全部历史仓位，并即时计算选中统计")
        select_visible_button.clicked.connect(self._select_visible_position_history_items)
        top.addWidget(select_visible_button)
        clear_selected_button = QPushButton("清空勾选")
        clear_selected_button.setToolTip("清除全部历史仓位勾选，不影响筛选条件或备注")
        clear_selected_button.clicked.connect(self._clear_selected_position_history_items)
        top.addWidget(clear_selected_button)
        edit_button = QPushButton("编辑备注")
        edit_button.clicked.connect(self.edit_selected_position_history_note)
        top.addWidget(edit_button)
        export_button = QPushButton("导出筛选结果")
        export_button.setToolTip("直接导出当前筛选结果，不执行网络同步")
        export_button.clicked.connect(
            lambda _checked=False: self.export_filtered_position_history(all_local=False)
        )
        self._position_export_filtered_button = export_button
        top.addWidget(export_button)
        layout.addLayout(top)

        filter_row = QGridLayout()
        filter_row.setHorizontalSpacing(8)
        filter_row.setVerticalSpacing(8)
        self._position_history_type_combo = QComboBox()
        self._position_history_margin_combo = QComboBox()
        for label, value in ACCOUNT_RECORD_TYPE_OPTIONS:
            self._position_history_type_combo.addItem(label, value)
        for label, value in HISTORY_MARGIN_MODE_FILTER_OPTIONS:
            self._position_history_margin_combo.addItem(label, value)
        self._position_history_asset_edit = QLineEdit()
        self._position_history_expiry_edit = QLineEdit()
        self._position_history_keyword_edit = QLineEdit()
        self._position_history_range_start_edit = QLineEdit()
        self._position_history_range_start_edit.setPlaceholderText("YYYYMMDD")
        self._position_history_range_start_edit.setText(self._default_position_history_start_text())
        self._position_history_range_start_edit.setMaxLength(8)
        self._position_history_range_end_edit = QLineEdit()
        self._position_history_range_end_edit.setPlaceholderText("YYYYMMDD")
        self._position_history_range_end_edit.setText(self._default_position_history_end_text())
        self._position_history_range_end_edit.setMaxLength(8)
        for widget in (
            self._position_history_type_combo,
            self._position_history_margin_combo,
            self._position_history_asset_edit,
            self._position_history_expiry_edit,
            self._position_history_keyword_edit,
        ):
            if isinstance(widget, QComboBox):
                widget.currentIndexChanged.connect(self._schedule_position_history_render)
            else:
                widget.textChanged.connect(self._schedule_position_history_render)
        self._position_history_range_start_edit.editingFinished.connect(self._schedule_position_history_render)
        self._position_history_range_end_edit.editingFinished.connect(self._schedule_position_history_render)
        pos_apply = QPushButton("应用筛选")
        pos_apply.clicked.connect(self._force_position_history_render)
        pos_clear = QPushButton("清空筛选")
        pos_clear.clicked.connect(self._clear_position_history_filters)
        pos_contract = QPushButton("带入合约")
        pos_contract.clicked.connect(self.apply_selected_option_to_position_history_search)
        pos_expiry = QPushButton("带入到期前缀")
        pos_expiry.clicked.connect(self.apply_selected_option_expiry_prefix_to_position_history_search)
        filter_row.addWidget(QLabel("类型"), 0, 0)
        filter_row.addWidget(self._position_history_type_combo, 0, 1)
        filter_row.addWidget(QLabel("保证金模式"), 0, 2)
        filter_row.addWidget(self._position_history_margin_combo, 0, 3)
        filter_row.addWidget(QLabel("标的"), 0, 4)
        filter_row.addWidget(self._position_history_asset_edit, 0, 5)
        filter_row.addWidget(QLabel("到期前缀"), 0, 6)
        filter_row.addWidget(self._position_history_expiry_edit, 0, 7)
        filter_row.addWidget(QLabel("搜索"), 0, 8)
        filter_row.addWidget(self._position_history_keyword_edit, 0, 9)
        filter_row.addWidget(pos_contract, 0, 10)
        filter_row.addWidget(pos_expiry, 0, 11)
        filter_row.addWidget(pos_apply, 0, 12)
        filter_row.addWidget(pos_clear, 0, 13)
        filter_row.addWidget(QLabel("本地开始"), 1, 0)
        filter_row.addWidget(self._position_history_range_start_edit, 1, 1)
        filter_row.addWidget(QLabel("本地结束"), 1, 2)
        filter_row.addWidget(self._position_history_range_end_edit, 1, 3)
        filter_row.addWidget(QLabel("YYYYMMDD 或 YYYY-MM-DD，留空则不过滤"), 1, 4, 1, 10)
        layout.addLayout(filter_row)

        self._position_history_table = self._build_history_table(
            ("选择", "平仓时间", "开仓时间", "持仓时间", "合约", "保证金模式", "持仓模式", "交易方向", "开仓均价", "平仓均价", "最大持仓（币/张）", "已平仓（币/张）", "手续费", "盈亏", "仓位状态", "备注"),
            stretch_columns={4, 15},
        )
        self._position_history_table.cellDoubleClicked.connect(self._on_position_history_table_clicked)
        self._position_history_table.itemChanged.connect(self._on_position_history_checkbox_changed)
        self._position_history_table.setColumnWidth(0, 50)
        self._position_history_table.setColumnWidth(1, 170)
        self._position_history_table.setColumnWidth(2, 170)
        self._position_history_table.setColumnWidth(12, 220)
        self._position_history_table.setColumnWidth(13, 240)
        layout.addWidget(self._position_history_table, 1)
        self._position_history_summary_label.setMinimumHeight(34)
        return tab

    def _build_history_table(self, headings: tuple[str, ...], *, stretch_columns: set[int]) -> QTableWidget:
        table = QTableWidget(0, len(headings))
        table.setHorizontalHeaderLabels(headings)
        table.setSortingEnabled(True)
        table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        table.verticalHeader().setVisible(False)
        header = table.horizontalHeader()
        header.setStretchLastSection(False)
        for index in range(len(headings)):
            header.setSectionResizeMode(
                index,
                QHeaderView.ResizeMode.Stretch if index in stretch_columns else QHeaderView.ResizeMode.Interactive,
            )
        default_widths = {
            "选择": 50,
            "时间": 180,
            "平仓时间": 180,
            "开仓时间": 180,
            "持仓时间": 135,
            "来源": 120,
            "类型": 90,
            "合约": 280,
            "状态": 145,
            "方向": 110,
            "持仓模式": 110,
            "交易方向": 130,
            "保证金模式": 120,
            "委托类型": 130,
            "委托价": 135,
            "成交价": 135,
            "委托量（币/张）": 200,
            "已成交（币/张）": 200,
            "成交量（币/张）": 200,
            "最大持仓（币/张）": 220,
            "已平仓（币/张）": 220,
            "手续费": 240,
            "止盈止损": 320,
            "订单ID": 220,
            "clOrdId": 300,
            "盈亏": 240,
            "已实现盈亏": 260,
            "仓位状态": 130,
            "备注": 320,
        }
        for index, label in enumerate(headings):
            width = default_widths.get(label)
            if width is not None:
                table.setColumnWidth(index, width)
        return table

    def _start_private_threads(self, *, force_restart: bool = False, start_history: bool = True) -> None:
        if self._runtime is None:
            return
        if hasattr(self, "_current_orders_refresh_label"):
            self._current_orders_refresh_label.hide()
        protection_manager = getattr(self, "_protection_manager", None)
        credentials = getattr(self._runtime, "credentials", None)
        if protection_manager is not None and credentials is not None:
            protection_manager.restore_for_profile(
                credentials,
                environment=str(getattr(self._runtime, "environment", "") or ""),
            )
        if force_restart:
            self._stop_private_threads()
        self._private_thread_generation += 1
        generation = self._private_thread_generation
        profile_name = self._last_profile_name or "-"
        _debug_log(f"[profile_switch] start_realtime_store | profile={profile_name} | generation={generation}")
        history_manager = getattr(self, "_history_sync_manager", None)
        self._history_sync_waiting_for_realtime = bool(start_history and history_manager is not None)
        self._history_sync_started_after_realtime = False
        if self._history_sync_waiting_for_realtime:
            # Current positions and pending orders are fetched by the shared
            # realtime reconcile worker in that order.  Historical fills,
            # historical orders and closed positions must not compete with
            # that urgent account check during the initial page load.
            self._history_sync_deferred_timer.start(15_000)
        self._realtime_store.start_if_needed(self._runtime)
        snapshot = self._realtime_store.snapshot_for(
            profile_name=self._last_profile_name,
            environment=str(getattr(self._runtime, "environment", "") or "").strip(),
        )
        if snapshot is None:
            if hasattr(self, "_set_account_status"):
                self._set_account_status("正在检查现有持仓...")
            if hasattr(self, "_set_order_status"):
                self._set_order_status("等待持仓检查完成后同步当前委托...")
        else:
            self._apply_realtime_snapshot(snapshot)
            if snapshot.source != "rest":
                if hasattr(self, "_set_account_status"):
                    self._set_account_status("已载入实时账户缓存，后台校验中")
                if hasattr(self, "_set_order_status"):
                    self._set_order_status("已载入实时委托缓存，后台校验中")
        if start_history and not self._history_sync_waiting_for_realtime:
            # Compatibility path for lightweight callers that do not install
            # the shared history manager around this widget.
            self._start_position_history_refresh(force_restart=False)
            self._start_order_history_refresh(force_restart=False)
            self._start_fill_history_refresh(force_restart=False)

    @Slot()
    def _start_deferred_history_sync(self) -> None:
        if not self._history_sync_waiting_for_realtime or self._history_sync_started_after_realtime:
            return
        # The timer is only a safety wake-up.  Never start lower-priority
        # history work while the urgent REST account check is still running.
        if bool(getattr(self._realtime_store, "_reconcile_in_flight", False)):
            self._history_sync_deferred_timer.start(5_000)
            return
        self._history_sync_deferred_timer.stop()
        self._history_sync_waiting_for_realtime = False
        self._history_sync_started_after_realtime = True
        self._request_history_sync(sources=("orders", "positions", "fills"), deep=False)

    def _clear_pending_order_filters(self) -> None:
        self._pending_type_combo.setCurrentIndex(0)
        self._pending_source_combo.setCurrentIndex(0)
        self._pending_state_combo.setCurrentIndex(0)
        self._pending_asset_edit.clear()
        self._pending_expiry_edit.clear()
        self._pending_keyword_edit.clear()

    def _clear_order_history_filters(self) -> None:
        self._order_history_type_combo.setCurrentIndex(0)
        self._order_history_source_combo.setCurrentIndex(0)
        self._order_history_state_combo.setCurrentIndex(0)
        self._order_history_asset_edit.clear()
        self._order_history_expiry_edit.clear()
        self._order_history_keyword_edit.clear()

    def _clear_fill_history_filters(self) -> None:
        self._fill_history_type_combo.setCurrentIndex(0)
        self._fill_history_side_combo.setCurrentIndex(0)
        self._fill_history_asset_edit.clear()
        self._fill_history_expiry_edit.clear()
        self._fill_history_keyword_edit.clear()

    def _clear_position_history_filters(self) -> None:
        self._position_history_filter_resetting = True
        self._position_history_type_combo.setCurrentIndex(0)
        self._position_history_margin_combo.setCurrentIndex(0)
        self._position_history_asset_edit.clear()
        self._position_history_expiry_edit.clear()
        self._position_history_keyword_edit.clear()
        self._position_history_range_start_edit.setText(self._default_position_history_start_text())
        self._position_history_range_end_edit.setText(self._default_position_history_end_text())
        self._position_history_filter_resetting = False
        self._force_position_history_render()

    def apply_selected_option_to_fill_history_search(self) -> None:
        inst_id = self._selected_option_inst_id_for_fill_history_shortcut()
        contract, _expiry_prefix = _option_search_shortcuts(inst_id)
        if not contract:
            QMessageBox.information(self, "带入合约", "请先在历史成交里选中一条期权记录，或在当前持仓里选中一条期权持仓。")
            return
        self._fill_history_keyword_edit.setText(contract)
        self._refresh_fill_history_table()

    def apply_selected_option_expiry_prefix_to_fill_history_search(self) -> None:
        inst_id = self._selected_option_inst_id_for_fill_history_shortcut()
        _contract, expiry_prefix = _option_search_shortcuts(inst_id)
        if not expiry_prefix:
            QMessageBox.information(self, "带入到期前缀", "请先在历史成交里选中一条期权记录，或在当前持仓里选中一条期权持仓。")
            return
        self._fill_history_expiry_edit.setText(expiry_prefix)
        self._refresh_fill_history_table()

    def apply_selected_option_to_current_order_search(self) -> None:
        inst_id = self._selected_option_inst_id_for_current_order_shortcut()
        contract, _expiry_prefix = _option_search_shortcuts(inst_id)
        if not contract:
            QMessageBox.information(self, "带入合约", "请先在当前委托里选中一条期权委托，或在当前持仓里选中一条期权持仓。")
            return
        self._pending_asset_edit.setText(contract)
        self._refresh_current_orders_table()

    def apply_selected_option_expiry_prefix_to_current_order_search(self) -> None:
        inst_id = self._selected_option_inst_id_for_current_order_shortcut()
        _contract, expiry_prefix = _option_search_shortcuts(inst_id)
        if not expiry_prefix:
            QMessageBox.information(self, "带入到期前缀", "请先在当前委托里选中一条期权委托，或在当前持仓里选中一条期权持仓。")
            return
        self._pending_expiry_edit.setText(expiry_prefix)
        self._refresh_current_orders_table()

    def apply_selected_option_to_order_history_search(self) -> None:
        inst_id = self._selected_option_inst_id_for_order_history_shortcut()
        contract, _expiry_prefix = _option_search_shortcuts(inst_id)
        if not contract:
            QMessageBox.information(self, "带入合约", "请先在历史委托里选中一条期权委托，或在当前持仓里选中一条期权持仓。")
            return
        self._order_history_asset_edit.setText(contract)
        self._refresh_order_history_table()

    def apply_selected_option_expiry_prefix_to_order_history_search(self) -> None:
        inst_id = self._selected_option_inst_id_for_order_history_shortcut()
        _contract, expiry_prefix = _option_search_shortcuts(inst_id)
        if not expiry_prefix:
            QMessageBox.information(self, "带入到期前缀", "请先在历史委托里选中一条期权委托，或在当前持仓里选中一条期权持仓。")
            return
        self._order_history_expiry_edit.setText(expiry_prefix)
        self._refresh_order_history_table()

    def apply_selected_option_to_position_history_search(self) -> None:
        inst_id = self._selected_option_inst_id_for_position_history_shortcut()
        contract, _expiry_prefix = _option_search_shortcuts(inst_id)
        if not contract:
            QMessageBox.information(self, "带入合约", "请先在历史仓位里选中一条期权记录，或在当前持仓里选中一条期权持仓。")
            return
        self._position_history_keyword_edit.setText(contract)
        self._force_position_history_render()

    def apply_selected_option_expiry_prefix_to_position_history_search(self) -> None:
        inst_id = self._selected_option_inst_id_for_position_history_shortcut()
        _contract, expiry_prefix = _option_search_shortcuts(inst_id)
        if not expiry_prefix:
            QMessageBox.information(self, "带入到期前缀", "请先在历史仓位里选中一条期权记录，或在当前持仓里选中一条期权持仓。")
            return
        self._position_history_expiry_edit.setText(expiry_prefix)
        self._force_position_history_render()

    def _selected_option_inst_id_for_fill_history_shortcut(self) -> str:
        row = self._fill_history_table.currentRow() if hasattr(self, "_fill_history_table") else -1
        if 0 <= row < len(self._visible_fill_history_items):
            item = self._visible_fill_history_items[row]
            if (item.inst_type or "").strip().upper() == "OPTION":
                return item.inst_id or ""
        position = self._selected_option_for_shortcut()
        return position.inst_id if position is not None else ""

    def _selected_option_inst_id_for_current_order_shortcut(self) -> str:
        items = getattr(self, "_current_order_rows", [])
        row = self._orders_table.currentRow() if hasattr(self, "_orders_table") else -1
        if 0 <= row < len(items):
            item = items[row]
            if (getattr(item, "inst_type", "") or "").strip().upper() == "OPTION":
                return getattr(item, "inst_id", "") or ""
        position = self._selected_option_for_shortcut()
        return position.inst_id if position is not None else ""

    def _selected_option_inst_id_for_order_history_shortcut(self) -> str:
        items = getattr(self, "_visible_order_history_items", [])
        row = self._order_history_table.currentRow() if hasattr(self, "_order_history_table") else -1
        if 0 <= row < len(items):
            item = items[row]
            if (item.inst_type or "").strip().upper() == "OPTION":
                return item.inst_id or ""
        position = self._selected_option_for_shortcut()
        return position.inst_id if position is not None else ""

    def _selected_option_inst_id_for_position_history_shortcut(self) -> str:
        item = self._selected_position_history_item()
        if item is not None and (item.inst_type or "").strip().upper() == "OPTION":
            return item.inst_id or ""
        position = self._selected_option_for_shortcut()
        return position.inst_id if position is not None else ""

    def _expand_fill_history_limit(self) -> None:
        self._fill_history_fetch_limit += 100
        profile_name = str(self._last_profile_name or "").strip()
        self._fill_history_items = load_local_fill_history(profile_name, self._note_environment())[: self._fill_history_fetch_limit]
        self._refresh_fill_history_table()

    def _expand_position_history_limit(self) -> None:
        self._position_history_fetch_limit += 100
        profile_name = str(self._last_profile_name or "").strip()
        self._position_history_items = load_local_position_history_all(profile_name, self._note_environment())[: self._position_history_fetch_limit]
        self._render_position_history_table()

    def _filtered_current_orders(self) -> list[OrderStatusView]:
        items = list(self._visible_orders)
        inst_type = str(self._pending_type_combo.currentData() or "").strip().upper()
        source_filter = str(self._pending_source_combo.currentData() or "").strip().lower()
        state_filter = str(self._pending_state_combo.currentData() or "").strip().lower()
        asset_filter = self._pending_asset_edit.text().strip().upper()
        expiry_filter = self._pending_expiry_edit.text().strip().upper()
        keyword = self._pending_keyword_edit.text().strip().upper()
        result: list[OrderStatusView] = []
        for item in items:
            if not _inst_type_filter_matches(item.inst_type, inst_type):
                continue
            feed_source = str(item.raw.get("_feed_source") or "").strip().lower()
            source_kind = str(item.raw.get("_source_kind") or "").strip().lower()
            if source_filter == "ws" and feed_source != "ws":
                continue
            if source_filter in {"normal", "algo"} and source_kind != source_filter:
                continue
            if state_filter and (item.state or "").strip().lower() != state_filter:
                continue
            if not state_filter and _current_order_state_is_terminal(item.state):
                continue
            inst_id = (item.inst_id or "").strip().upper()
            if asset_filter and not inst_id.startswith(asset_filter + "-"):
                continue
            if expiry_filter and not _history_expiry_filter_matches(inst_id, expiry_filter):
                continue
            if keyword:
                haystack = " ".join(
                    (
                        inst_id,
                        (item.state or ""),
                        (item.side or ""),
                        (item.pos_side or ""),
                        (item.ord_type or ""),
                        (item.ord_id or ""),
                        (item.client_order_id or ""),
                        str(item.raw.get("algoId") or ""),
                        str(item.raw.get("algoClOrdId") or ""),
                    )
                ).upper()
                if keyword not in haystack:
                    continue
            result.append(item)
        return result

    def _cached_order_instrument(self, inst_id: str):
        cache = getattr(self, "_current_order_instruments", {})
        instrument = cache.get(inst_id)
        if instrument is None:
            getter = getattr(self._shared_client, "_get_cached_instrument", None)
            try:
                instrument = getter(inst_id) if callable(getter) else None
            except Exception:
                instrument = None
            if instrument is not None:
                cache[inst_id] = instrument
                self._current_order_instruments = cache
        if instrument is None and inst_id not in self._order_instrument_attempted:
            self._order_instrument_attempted.add(inst_id)
            self._order_instrument_pending.add(inst_id)
            if not self._order_instrument_timer.isActive():
                self._order_instrument_timer.start(0)
        return instrument

    def _start_order_instrument_fetch(self) -> None:
        if self._shutdown_in_progress or self._order_instrument_thread is not None or not self._order_instrument_pending:
            return
        inst_ids = sorted(self._order_instrument_pending)
        self._order_instrument_pending.clear()
        thread = _OrderInstrumentMetadataThread(inst_ids, self)
        self._order_instrument_thread = thread
        thread.loaded.connect(self._apply_order_instruments)
        thread.finished.connect(lambda: self._finish_order_instrument_fetch(thread))
        thread.start()

    def _apply_order_instruments(self, result: object) -> None:
        if self._shutdown_in_progress or not isinstance(result, dict) or not result:
            return
        cache = dict(getattr(self, "_current_order_instruments", {}) or {})
        cache.update(result)
        self._current_order_instruments = cache
        self._refresh_current_orders_table()
        self._refresh_order_history_table()

    def _finish_order_instrument_fetch(self, thread: QThread) -> None:
        if self._order_instrument_thread is thread:
            self._order_instrument_thread = None
        cache = getattr(self, "_current_order_instruments", {}) or {}
        for inst_id in getattr(thread, "_inst_ids", ()):
            if inst_id not in cache:
                self._order_instrument_attempted.discard(inst_id)
        thread.deleteLater()
        if self._order_instrument_pending and not self._shutdown_in_progress:
            self._order_instrument_timer.start(0)

    def _stop_order_instrument_fetch(self) -> None:
        self._order_instrument_timer.stop()
        thread = self._order_instrument_thread
        if thread is not None:
            self._order_instrument_thread = None
            thread.requestInterruption()
            self._retire_thread(thread)

    def _format_current_order_size_with_coin(self, order: object, *, filled: bool) -> str:
        instruments = dict(self._position_instruments)
        inst_id = str(getattr(order, "inst_id", "") or "").strip()
        inst_type = str(getattr(order, "inst_type", "") or "").upper()
        if inst_id and inst_type in {"SWAP", "FUTURES", "OPTION"} and inst_id not in instruments:
            instrument = self._cached_order_instrument(inst_id)
            if instrument is not None:
                instruments[inst_id] = instrument
        return _format_trade_order_size_with_coin(order, instruments, filled=filled)

    def _format_order_history_size_with_coin(self, order: object, *, filled: bool) -> str:
        instruments = dict(getattr(self, "_position_instruments", {}) or {})
        instruments.update(dict(getattr(self, "_fill_history_instruments", {}) or {}))
        instruments.update(dict(getattr(self, "_position_history_instruments", {}) or {}))
        inst_id = str(getattr(order, "inst_id", "") or "").strip()
        inst_type = str(getattr(order, "inst_type", "") or "").upper()
        if inst_id and inst_type in {"SWAP", "FUTURES", "OPTION"} and inst_id not in instruments:
            instrument = self._cached_order_instrument(inst_id)
            if instrument is not None:
                instruments[inst_id] = instrument
        return _format_trade_order_size_with_coin(order, instruments, filled=filled)
    def _refresh_current_orders_table(self) -> None:
        if not hasattr(self, "_orders_table"):
            return
        filtered = self._filtered_current_orders()
        selected_ord_id = ""
        row = self._orders_table.currentRow()
        if 0 <= row < len(filtered):
            selected_ord_id = filtered[row].ord_id
        self._orders_summary_label.setText(f"当前委托：{len(filtered)} 条")
        table_rows: list[tuple[object, tuple[str, ...]]] = []
        for row, order in enumerate(filtered):
            item = _current_order_view_to_trade_order_item(order)
            feed_source = str(order.raw.get("_feed_source") or "").strip().lower()
            source_kind = str(order.raw.get("_source_kind") or "").strip().lower()
            if feed_source == "rest_pending" and source_kind == "algo":
                source_label = "算法委托"
            elif feed_source == "rest_pending":
                source_label = "交易所委托"
            else:
                source_label = "实时推送"
            values = (
                _format_okx_ms_timestamp(order.update_time or order.created_time),
                source_label,
                _format_instrument_type(order.inst_type),
                order.inst_id or "-",
                _format_trade_order_state(order.state),
                _format_history_side(order.side or "-", order.pos_side or ""),
                _format_trade_order_type(order.ord_type),
                _format_trade_order_price(order.price, order.inst_id, order.inst_type or ""),
                self._format_current_order_size_with_coin(order, filled=False),
                self._format_current_order_size_with_coin(order, filled=True),
                _format_trade_order_fee_cell(item),
                _format_trade_order_tp_sl(item),
                item.order_id or item.algo_id or "-",
                item.client_order_id or item.algo_client_order_id or "-",
            )
            identity = OrderFeedThread._view_identity(order) or ("row", row, order.inst_id, order.update_time)
            table_rows.append((identity, values))
        previous_rows = getattr(self, "_current_order_table_rows", ())
        delta = keyed_row_delta(previous_rows, table_rows)
        if delta.structure_changed:
            self._orders_table.setRowCount(len(table_rows))
            for row, (_identity, values) in enumerate(table_rows):
                self._set_table_row(self._orders_table, row, values, left_align={3, 13})
        else:
            changed_keys = set(delta.changed_keys)
            for row, (identity, values) in enumerate(table_rows):
                if identity in changed_keys:
                    self._update_table_row(self._orders_table, row, values, left_align={3, 13})
        self._current_order_table_rows = tuple(table_rows)
        self._current_order_rows = filtered
        self._restore_table_selection(self._orders_table, filtered, selected_ord_id, lambda item: item.ord_id or "")
        self._refresh_current_order_detail()

    def _refresh_current_order_detail(self) -> None:
        if not hasattr(self, "_orders_detail"):
            return
        items = getattr(self, "_current_order_rows", [])
        row = self._orders_table.currentRow() if hasattr(self, "_orders_table") else -1
        if row < 0 or row >= len(items):
            if hasattr(self, "_orders_detail"):
                self._orders_detail.setPlainText("这里会显示选中当前委托的详情。")
            return
        order = items[row]
        item = _current_order_view_to_trade_order_item(order)
        lines = [
            f"时间：{_format_okx_ms_timestamp(order.update_time or order.created_time)}",
            f"合约：{order.inst_id or '-'}",
            f"类型：{order.inst_type or '-'}",
            f"状态：{_format_trade_order_state(order.state)}",
            f"方向：{_format_history_side(order.side or '-', order.pos_side or '')}",
            f"委托类型：{order.ord_type or '-'}",
            f"委托价：{_format_trade_order_price(order.price, order.inst_id, order.inst_type or '')}",
            f"委托量：{self._format_current_order_size_with_coin(order, filled=False)}",
            f"已成交：{self._format_current_order_size_with_coin(order, filled=True)}",
            f"交易模式：{order.td_mode or '-'}",
            f"订单ID：{order.ord_id or '-'}",
            f"clOrdId：{order.client_order_id or '-'}",
            "",
            json.dumps(order.raw, ensure_ascii=False, indent=2, sort_keys=True),
        ]
        self._orders_detail.setPlainText(
            f"{_build_trade_order_detail_text(item)}\n\n{json.dumps(order.raw, ensure_ascii=False, indent=2, sort_keys=True)}"
        )

    def _selected_current_order(self) -> OrderStatusView | None:
        if not hasattr(self, "_orders_table"):
            return None
        filtered = getattr(self, "_current_order_rows", None)
        if not isinstance(filtered, list):
            filtered = self._filtered_current_orders()
        row = self._orders_table.currentRow()
        if row < 0 or row >= len(filtered):
            return None
        item = filtered[row]
        return item if isinstance(item, OrderStatusView) else None

    @staticmethod
    def _parse_current_order_amend_price(text: str, label: str) -> Decimal | None:
        value = text.strip()
        if not value:
            return None
        try:
            price = Decimal(value)
        except Exception as exc:  # noqa: BLE001
            raise ValueError(f"{label}必须是有效数字") from exc
        if not price.is_finite() or price <= 0:
            raise ValueError(f"{label}必须大于 0")
        return price

    def _current_order_tp_sl_preview_context(
        self,
        order: OrderStatusView,
        item: OkxTradeOrderItem,
    ) -> dict[str, object]:
        inst_id = str(item.inst_id or order.inst_id or "").strip().upper()
        base_currency = inst_id.split("-", 1)[0] if inst_id else ""
        positions = [
            position
            for position in getattr(self, "_raw_positions", ())
            if str(getattr(position, "inst_id", "") or "").strip().upper() == inst_id
        ]
        order_pos_side = str(item.pos_side or order.pos_side or "").strip().lower()
        matching = [
            position
            for position in positions
            if order_pos_side and str(getattr(position, "pos_side", "") or "").strip().lower() == order_pos_side
        ]
        candidates = matching if order_pos_side in {"long", "short"} else positions
        position = candidates[0] if len(candidates) == 1 else None
        instrument = (
            getattr(self, "_position_instruments", {}).get(inst_id)
            or getattr(self, "_current_order_instruments", {}).get(inst_id)
        )
        ticker = getattr(self, "_position_tickers", {}).get(inst_id)

        def decimal_from(*values: object) -> Decimal | None:
            for value in values:
                parsed = _position_kline_positive_decimal(value)
                if parsed is not None:
                    return parsed
            return None

        raw_order = order.raw if isinstance(order.raw, dict) else {}
        raw_position = getattr(position, "raw", {}) if position is not None else {}
        raw_position = raw_position if isinstance(raw_position, dict) else {}
        latest_price = decimal_from(
            getattr(ticker, "last", None),
            getattr(ticker, "mark", None),
            getattr(ticker, "index", None),
            getattr(position, "mark_price", None) if position is not None else None,
            getattr(position, "last_price", None) if position is not None else None,
            raw_order.get("lastPx"),
            raw_order.get("markPx"),
        )
        entry_price = decimal_from(
            getattr(position, "avg_price", None) if position is not None else None,
            raw_position.get("avgPx"),
            raw_position.get("openAvgPx"),
            item.price,
        )
        liquidation_price = decimal_from(
            getattr(position, "liquidation_price", None) if position is not None else None,
            raw_position.get("liqPx"),
        )
        quantity = decimal_from(
            abs(getattr(position, "position", Decimal("0"))) if position is not None else None,
            abs(item.size) if isinstance(item.size, Decimal) else item.size,
        )
        instrument_type = str(getattr(instrument, "inst_type", "") or item.inst_type or "").strip().upper()
        base_quantity = None
        contract_value = None
        if instrument is not None:
            base_quantity = _position_kline_base_quantity(
                quantity,
                instrument=instrument,
                base_currency=base_currency,
                reference_price=latest_price,
            )
            if getattr(instrument, "ct_val", None) is not None and instrument.ct_val > 0:
                multiplier = instrument.ct_mult if instrument.ct_mult is not None and instrument.ct_mult > 0 else Decimal("1")
                contract_value = instrument.ct_val * multiplier
        elif instrument_type == "SPOT":
            base_quantity = quantity

        position_direction = order_pos_side if position is not None and order_pos_side in {"long", "short"} else ""
        if not position_direction and position is not None:
            candidate = str(getattr(position, "pos_side", "") or "").strip().lower()
            if candidate in {"long", "short"}:
                position_direction = candidate
            elif candidate in {"net", ""}:
                position_size = getattr(position, "position", None)
                if position_size is not None:
                    try:
                        signed_size = Decimal(str(position_size))
                        if signed_size.is_finite() and signed_size != 0:
                            position_direction = "long" if signed_size > 0 else "short"
                    except (ArithmeticError, ValueError, TypeError):
                        pass

        if base_quantity is not None:
            quantity_text = f"{format_decimal(base_quantity)} {base_currency or '币'}"
            holding_text = f"{format_decimal_fixed(base_quantity, 4)} {base_currency or '币'}"
        elif quantity is not None:
            quantity_text = f"{format_decimal(quantity)} 张"
            holding_text = f"{format_decimal(quantity)} 张"
        else:
            quantity_text = holding_text = "暂无"
        parts = inst_id.split("-")
        pnl_currency = str(
            getattr(instrument, "settle_ccy", None) if instrument is not None else None
        ).strip().upper() or (parts[1] if len(parts) > 1 else "USDT")
        return {
            "entry_price": entry_price,
            "latest_price": latest_price,
            "liquidation_price": liquidation_price,
            "quantity": quantity,
            "base_quantity": base_quantity,
            "contract_value": contract_value,
            "contract_value_currency": (
                str(getattr(instrument, "ct_val_ccy", None) or base_currency).strip().upper()
                if instrument is not None
                else base_currency
            ),
            "base_currency": base_currency,
            "instrument_type": instrument_type,
            "position_direction": position_direction,
            "pnl_currency": pnl_currency,
            "quantity_text": quantity_text,
            "holding_text": holding_text,
        }

    def _amend_selected_current_order(self) -> None:
        self._order_actions.edit()

    def _order_action_runtime(self):
        return self._runtime if self._ensure_runtime_ready(force_unlock=True) else None

    def _legacy_amend_selected_current_order(self) -> None:
        if self._current_order_amending:
            QMessageBox.information(self, "修改止盈止损", "当前已有一笔改单请求在处理中，请稍等。")
            return
        if self._current_order_canceling:
            QMessageBox.information(self, "修改止盈止损", "当前正在撤单，请等待撤单完成后再修改。")
            return
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        order = self._selected_current_order()
        if order is None:
            QMessageBox.information(self, "修改止盈止损", "请先在当前委托里选中一条委托。")
            return
        item = _current_order_view_to_trade_order_item(order)
        if item.source_kind not in {"algo", "normal"}:
            QMessageBox.information(
                self,
                "修改止盈止损",
                f"暂不支持修改来源为“{item.source_label or item.source_kind or '未知'}”的委托。",
            )
            return
        if item.source_kind == "algo":
            if not (item.algo_id or item.algo_client_order_id or item.client_order_id):
                QMessageBox.information(self, "修改止盈止损", "这条算法委托缺少可用订单 ID，暂时无法修改。")
                return
        elif not (item.order_id or item.client_order_id):
            QMessageBox.information(self, "修改止盈止损", "这条委托缺少可用订单 ID，暂时无法修改。")
            return

        dialog = _CurrentOrderTpSlDialog(
            self,
            item,
            preview_context=self._current_order_tp_sl_preview_context(order, item),
        )
        if dialog.exec() != QDialog.DialogCode.Accepted:
            return
        tp_text, sl_text = dialog.values()
        try:
            new_tp = self._parse_current_order_amend_price(tp_text, "止盈触发价")
            new_sl = self._parse_current_order_amend_price(sl_text, "止损触发价")
        except ValueError as exc:
            QMessageBox.warning(self, "修改止盈止损", str(exc))
            return
        if new_tp is None and new_sl is None:
            QMessageBox.information(self, "修改止盈止损", "至少填写一个要修改的触发价。")
            return

        changes: list[str] = []
        if new_tp is not None:
            changes.append(f"止盈 {new_tp}")
        if new_sl is not None:
            changes.append(f"止损 {new_sl}")
        if QMessageBox.question(
            self,
            "确认修改止盈止损",
            (
                f"确认修改 {order.inst_id or '-'} 的止盈止损吗？\n\n"
                f"委托类型：{order.ord_type or '-'}\n"
                f"修改内容：{'；'.join(changes)}\n"
                "留空的项目不会改变。"
            ),
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
            QMessageBox.StandardButton.No,
        ) != QMessageBox.StandardButton.Yes:
            return
        runtime = self._runtime
        if runtime is None:
            QMessageBox.warning(self, "修改止盈止损", "当前没有 API 凭证，无法发起改单。")
            return

        self._current_order_amending = True
        self._orders_summary_label.setText(
            f"正在修改止盈止损：{order.inst_id or '-'} | {'；'.join(changes)}"
        )
        threading.Thread(
            target=self._amend_selected_current_order_worker,
            args=(runtime.credentials, self._note_environment(), order, new_tp, new_sl),
            daemon=True,
        ).start()

    def _amend_selected_current_order_worker(
        self,
        credentials: Credentials,
        environment: str,
        order: OrderStatusView,
        new_tp: Decimal | None,
        new_sl: Decimal | None,
    ) -> None:
        try:
            result = self._amend_selected_current_order_request(
                credentials,
                environment=environment,
                order=order,
                new_tp=new_tp,
                new_sl=new_sl,
            )
            if _current_order_cancel_result_failed(result):
                self._ui_callback.emit(
                    lambda order=order, message=self._current_order_amend_result_error_message(order, result), environment=environment: self._apply_current_order_amend_error(
                        order,
                        message,
                        environment,
                    )
                )
                return
            note = ""
            effective_environment = environment
        except Exception as exc:  # noqa: BLE001
            message = str(exc)
            if "50101" in message and "current environment" in message:
                alternate = "live" if environment == "demo" else "demo"
                try:
                    result = self._amend_selected_current_order_request(
                        credentials,
                        environment=alternate,
                        order=order,
                        new_tp=new_tp,
                        new_sl=new_sl,
                    )
                    if _current_order_cancel_result_failed(result):
                        self._ui_callback.emit(
                            lambda order=order, message=self._current_order_amend_result_error_message(order, result), environment=alternate: self._apply_current_order_amend_error(
                                order,
                                message,
                                environment,
                            )
                        )
                        return
                    note = f"改单自动切换到{'实盘' if alternate == 'live' else '模拟'}环境执行。"
                    effective_environment = alternate
                except Exception as retry_exc:  # noqa: BLE001
                    self._ui_callback.emit(
                        lambda order=order, message=str(retry_exc), environment=environment: self._apply_current_order_amend_error(
                            order,
                            message,
                            environment,
                        )
                    )
                    return
            else:
                self._ui_callback.emit(
                    lambda order=order, message=message, environment=environment: self._apply_current_order_amend_error(
                        order,
                        message,
                        environment,
                    )
                )
                return
        self._ui_callback.emit(
            lambda order=order, result=result, note=note, effective_environment=effective_environment: self._apply_current_order_amend_result(
                order,
                result,
                note,
                effective_environment,
            )
        )

    def _amend_selected_current_order_request(
        self,
        credentials: Credentials,
        *,
        environment: str,
        order: OrderStatusView,
        new_tp: Decimal | None,
        new_sl: Decimal | None,
    ) -> OkxOrderResult:
        item = _current_order_view_to_trade_order_item(order)
        common = {
            "new_take_profit_trigger_price": new_tp,
            "new_take_profit_order_price": item.take_profit_order_price,
            "new_take_profit_trigger_price_type": item.take_profit_trigger_price_type,
            "new_stop_loss_trigger_price": new_sl,
            "new_stop_loss_order_price": item.stop_loss_order_price,
            "new_stop_loss_trigger_price_type": item.stop_loss_trigger_price_type,
        }
        if item.source_kind == "algo":
            return self._shared_client.amend_algo_order(
                credentials,
                environment=environment,
                inst_id=item.inst_id,
                algo_id=item.algo_id or None,
                algo_cl_ord_id=item.algo_client_order_id or item.client_order_id or None,
                **common,
            )
        return self._shared_client.amend_order(
            credentials,
            environment=environment,
            inst_id=item.inst_id,
            ord_id=item.order_id or None,
            cl_ord_id=item.client_order_id or None,
            **common,
        )

    @staticmethod
    def _current_order_amend_result_error_message(order: OrderStatusView, result: OkxOrderResult) -> str:
        amend_id = _current_order_view_cancel_reference(order) or result.ord_id or result.cl_ord_id or "-"
        return (
            f"{_current_order_view_source_label(order)} 修改止盈止损失败。\n\n"
            f"合约：{order.inst_id or '-'}\n"
            f"标识：{amend_id}\n"
            f"返回：sCode={result.s_code or '-'} | sMsg={result.s_msg or 'unknown'}"
        )

    def _apply_current_order_amend_result(
        self,
        order: OrderStatusView,
        result: OkxOrderResult,
        note: str,
        effective_environment: str,
    ) -> None:
        self._current_order_amending = False
        amend_id = _current_order_view_cancel_reference(order) or result.ord_id or result.cl_ord_id or "-"
        summary = f"止盈止损修改请求已提交：{order.inst_id or '-'} | {amend_id}"
        if note:
            summary = f"{summary} | {note}"
        self._orders_summary_label.setText(summary)
        QMessageBox.information(
            self,
            "修改结果",
            (
                "止盈止损修改请求已提交。\n\n"
                f"来源：{_current_order_view_source_label(order)}\n"
                f"合约：{order.inst_id or '-'}\n"
                f"环境：{'实盘 live' if effective_environment == 'live' else '模拟 demo'}\n"
                f"标识：{amend_id}\n"
                f"返回：sCode={result.s_code} | sMsg={result.s_msg or 'accepted'}"
            ),
        )
        self.refresh_view()
        self._refresh_order_history()

    def _apply_current_order_amend_error(
        self,
        order: OrderStatusView,
        message: str,
        environment: str,
    ) -> None:
        self._current_order_amending = False
        friendly_message = _format_network_error_message(message)
        self._orders_summary_label.setText(f"修改止盈止损失败：{friendly_message}")
        QMessageBox.warning(
            self,
            "修改止盈止损失败",
            (
                f"{_current_order_view_source_label(order)} 修改止盈止损失败。\n\n"
                f"环境：{'实盘 live' if environment == 'live' else '模拟 demo'}\n"
                f"合约：{order.inst_id or '-'}\n"
                f"原因：{friendly_message}"
            ),
        )

    def _cancel_selected_current_order(self) -> None:
        if self._current_order_canceling:
            QMessageBox.information(self, "撤单", "当前已有一笔撤单请求在处理中，请稍等。")
            return
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        order = self._selected_current_order()
        if order is None:
            QMessageBox.information(self, "撤单", "请先在当前委托里选中一条要撤销的委托。")
            return
        owner_label = _current_order_view_owner_display_label(order)
        cancel_id = _current_order_view_cancel_reference(order)
        if not cancel_id:
            QMessageBox.information(self, "撤单", "这条委托缺少可用订单 ID，暂时无法撤单。")
            return
        source_notice = ""
        if owner_label == "未识别来源":
            source_notice = "\n\n提示：这条委托没有匹配到本程序 clOrdId 规则，将按交易所订单标识直接发起撤单。"
        confirm_message = (
            f"确认撤销这条{_current_order_view_source_label(order)}吗？\n\n"
            f"程序来源：{owner_label}\n"
            f"合约：{order.inst_id or '-'}\n"
            f"方向：{_format_history_side(order.side or '-', order.pos_side or '')}\n"
            f"状态：{_format_trade_order_state(order.state)}\n"
            f"标识：{cancel_id}"
            f"{source_notice}"
        )
        if not QMessageBox.question(
            self,
            "撤单确认",
            confirm_message,
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
            QMessageBox.StandardButton.No,
        ) == QMessageBox.StandardButton.Yes:
            return
        runtime = self._runtime
        if runtime is None:
            QMessageBox.warning(self, "撤单", "当前没有 API 凭证，无法发起撤单。")
            return
        self._current_order_canceling = True
        self._orders_summary_label.setText(
            f"正在撤单：{_current_order_view_source_label(order)} | {order.inst_id or '-'} | {cancel_id}"
        )
        threading.Thread(
            target=self._cancel_selected_current_order_worker,
            args=(runtime.credentials, self._note_environment(), order, owner_label),
            daemon=True,
        ).start()

    def _cancel_selected_current_order_worker(
        self,
        credentials: Credentials,
        environment: str,
        order: OrderStatusView,
        owner_label: str,
    ) -> None:
        try:
            result = self._cancel_selected_current_order_request(credentials, environment=environment, order=order)
            if _current_order_cancel_result_failed(result):
                self._ui_callback.emit(
                    lambda order=order, owner_label=owner_label, message=_current_order_cancel_result_error_message(order, result), environment=environment: self._apply_current_order_cancel_error(
                        order,
                        owner_label,
                        message,
                        environment,
                    )
                )
                return
            note = ""
            effective_environment = environment
        except Exception as exc:  # noqa: BLE001
            message = str(exc)
            if "50101" in message and "current environment" in message:
                alternate = "live" if environment == "demo" else "demo"
                try:
                    result = self._cancel_selected_current_order_request(credentials, environment=alternate, order=order)
                    if _current_order_cancel_result_failed(result):
                        self._ui_callback.emit(
                            lambda order=order, owner_label=owner_label, message=_current_order_cancel_result_error_message(order, result), environment=alternate: self._apply_current_order_cancel_error(
                                order,
                                owner_label,
                                message,
                                environment,
                            )
                        )
                        return
                    note = f"撤单自动切换到{'实盘' if alternate == 'live' else '模拟'}环境执行。"
                    effective_environment = alternate
                except Exception as retry_exc:  # noqa: BLE001
                    self._ui_callback.emit(
                        lambda order=order, owner_label=owner_label, message=str(retry_exc), environment=environment: self._apply_current_order_cancel_error(
                            order,
                            owner_label,
                            message,
                            environment,
                        )
                    )
                    return
            else:
                self._ui_callback.emit(
                    lambda order=order, owner_label=owner_label, message=message, environment=environment: self._apply_current_order_cancel_error(
                        order,
                        owner_label,
                        message,
                        environment,
                    )
                )
                return
        self._ui_callback.emit(
            lambda order=order, result=result, owner_label=owner_label, note=note, effective_environment=effective_environment: self._apply_current_order_cancel_result(
                order,
                result,
                owner_label,
                note,
                effective_environment,
            )
        )

    def _cancel_selected_current_order_request(
        self,
        credentials: Credentials,
        *,
        environment: str,
        order: OrderStatusView,
    ) -> OkxOrderResult:
        item = _current_order_view_to_trade_order_item(order)
        if item.source_kind == "algo":
            return self._shared_client.cancel_algo_order(
                credentials,
                environment=environment,
                inst_id=item.inst_id,
                algo_id=item.algo_id or None,
                algo_cl_ord_id=item.algo_client_order_id or item.client_order_id or None,
            )
        return self._shared_client.cancel_order_by_id(
            credentials,
            environment=environment,
            inst_id=item.inst_id,
            ord_id=item.order_id or None,
            cl_ord_id=item.client_order_id or None,
        )

    def _apply_current_order_cancel_result(
        self,
        order: OrderStatusView,
        result: OkxOrderResult,
        owner_label: str,
        note: str,
        effective_environment: str,
    ) -> None:
        self._current_order_canceling = False
        cancel_id = _current_order_view_cancel_reference(order) or result.ord_id or result.cl_ord_id or "-"
        summary = f"撤单请求已提交：{order.inst_id or '-'} | {cancel_id}"
        if note:
            summary = f"{summary} | {note}"
        self._orders_summary_label.setText(summary)
        QMessageBox.information(
            self,
            "撤单结果",
            (
                "撤单请求已提交。\n\n"
                f"程序来源：{owner_label}\n"
                f"来源：{_current_order_view_source_label(order)}\n"
                f"合约：{order.inst_id or '-'}\n"
                f"标识：{cancel_id}\n"
                f"返回：sCode={result.s_code} | sMsg={result.s_msg or 'accepted'}"
            ),
        )
        self.refresh_view()
        self._refresh_order_history()

    def _apply_current_order_cancel_error(
        self,
        order: OrderStatusView,
        owner_label: str,
        message: str,
        environment: str,
    ) -> None:
        self._current_order_canceling = False
        friendly_message = _format_network_error_message(message)
        self._orders_summary_label.setText(f"撤单失败：{friendly_message}")
        QMessageBox.warning(
            self,
            "撤单失败",
            (
                f"{_current_order_view_source_label(order)} 撤单失败。\n\n"
                f"程序来源：{owner_label}\n"
                f"环境：{'实盘 live' if environment == 'live' else '模拟 demo'}\n"
                f"合约：{order.inst_id or '-'}\n"
                f"原因：{friendly_message}"
            ),
        )

    def _filtered_order_history_items(self) -> list[OkxTradeOrderItem]:
        inst_type = str(self._order_history_type_combo.currentData() or "").strip().upper()
        source_filter = str(self._order_history_source_combo.currentData() or "").strip().lower()
        state_filter = str(self._order_history_state_combo.currentData() or "").strip().lower()
        asset_filter = self._order_history_asset_edit.text().strip().upper()
        expiry_filter = self._order_history_expiry_edit.text().strip().upper()
        keyword = self._order_history_keyword_edit.text().strip().upper()
        result: list[OkxTradeOrderItem] = []
        for item in self._order_history_items:
            if not _inst_type_filter_matches(item.inst_type, inst_type):
                continue
            if source_filter and (item.source_kind or "").strip().lower() != source_filter:
                continue
            if state_filter and (item.state or "").strip().lower() != state_filter:
                continue
            inst_id = (item.inst_id or "").strip().upper()
            if asset_filter and not inst_id.startswith(asset_filter + "-"):
                continue
            if expiry_filter and not _history_expiry_filter_matches(inst_id, expiry_filter):
                continue
            if keyword:
                haystack = " ".join(
                    (
                        inst_id,
                        item.source_label or "",
                        item.state or "",
                        item.side or "",
                        item.pos_side or "",
                        item.ord_type or "",
                        item.client_order_id or "",
                        item.algo_client_order_id or "",
                    )
                ).upper()
                if keyword not in haystack:
                    continue
            result.append(item)
        return result

    def _refresh_order_history_table(self) -> None:
        if not hasattr(self, "_order_history_table"):
            return
        filtered = self._filtered_order_history_items()
        selected_key = ""
        row = self._order_history_table.currentRow()
        if 0 <= row < len(filtered):
            selected_key = filtered[row].order_id or filtered[row].client_order_id or ""
        self._visible_order_history_items = filtered
        self._order_history_summary_label.setText(f"历史委托：当前显示 {len(filtered)}/{len(self._order_history_items)}")
        self._order_history_table.setRowCount(len(filtered))
        for row, item in enumerate(filtered):
            values = (
                _format_okx_ms_timestamp(item.update_time or item.created_time),
                _format_order_source(item.source_label),
                _format_instrument_type(item.inst_type),
                item.inst_id or "-",
                _format_trade_order_state(item.state),
                _format_history_side(item.side, item.pos_side),
                _format_trade_order_type(item.ord_type),
                _format_trade_order_price(item.price, item.inst_id, item.inst_type),
                self._format_order_history_size_with_coin(item, filled=False),
                self._format_order_history_size_with_coin(item, filled=True),
                _format_trade_order_fee_cell(item, self._order_history_usdt_prices),
                _format_trade_order_tp_sl(item),
                item.order_id or item.algo_id or "-",
                item.client_order_id or item.algo_client_order_id or "-",
            )
            self._set_table_row(self._order_history_table, row, values, left_align={3, 13})
        self._restore_table_selection(
            self._order_history_table,
            filtered,
            selected_key,
            lambda item: item.order_id or item.client_order_id or "",
        )
        self._refresh_order_history_detail()

    def _refresh_order_history_detail(self) -> None:
        if not hasattr(self, "_order_history_detail"):
            return
        row = self._order_history_table.currentRow() if hasattr(self, "_order_history_table") else -1
        if row < 0 or row >= len(self._visible_order_history_items):
            if hasattr(self, "_order_history_detail"):
                self._order_history_detail.setPlainText("这里会显示选中历史委托的详情。")
            return
        item = self._visible_order_history_items[row]
        text = _build_trade_order_detail_text(item)
        self._order_history_detail.setPlainText(
            "\n\n".join((text, json.dumps(item.raw, ensure_ascii=False, indent=2, sort_keys=True)))
        )

    def _filtered_fill_history_items(self) -> list[OkxFillHistoryItem]:
        inst_type = str(self._fill_history_type_combo.currentData() or "").strip().upper()
        side_filter = str(self._fill_history_side_combo.currentData() or "").strip().lower()
        asset_filter = self._fill_history_asset_edit.text().strip().upper()
        expiry_filter = self._fill_history_expiry_edit.text().strip().upper()
        keyword = self._fill_history_keyword_edit.text().strip().upper()
        result: list[OkxFillHistoryItem] = []
        for item in self._fill_history_items:
            if not _inst_type_filter_matches(item.inst_type, inst_type):
                continue
            if side_filter and side_filter not in {(item.side or "").strip().lower(), (item.pos_side or "").strip().lower()}:
                continue
            inst_id = (item.inst_id or "").strip().upper()
            if asset_filter and not inst_id.startswith(asset_filter + "-"):
                continue
            if expiry_filter and not _history_expiry_filter_matches(inst_id, expiry_filter):
                continue
            if keyword:
                haystack = " ".join(
                    (inst_id, item.inst_type or "", item.side or "", item.pos_side or "", item.exec_type or "")
                ).upper()
                if keyword not in haystack:
                    continue
            result.append(item)
        return result

    def _refresh_fill_history_table(self) -> None:
        if not hasattr(self, "_fill_history_table"):
            return
        filtered = self._filtered_fill_history_items()
        selected_key = ""
        table = self._fill_history_table
        row = table.currentRow()
        if 0 <= row < len(filtered):
            selected_key = filtered[row].trade_id or filtered[row].order_id or ""
        self._visible_fill_history_items = filtered
        self._fill_history_summary_label.setText(f"历史成交：当前显示 {len(filtered)}/{len(self._fill_history_items)}")
        header = table.horizontalHeader()
        sorting_enabled = table.isSortingEnabled()
        sort_column = header.sortIndicatorSection()
        sort_order = header.sortIndicatorOrder()
        # QTableWidget may move a row immediately after setItem() when sorting
        # is enabled.  Disable it for the complete write, otherwise one fill's
        # cells can be split across several rows and leave apparent blank rows.
        table.setSortingEnabled(False)
        try:
            table.setRowCount(len(filtered))
            for row, item in enumerate(filtered):
                values = (
                    _format_okx_ms_timestamp(item.fill_time),
                    _format_instrument_type(item.inst_type),
                    item.inst_id or "-",
                    _format_history_side(item.side, item.pos_side),
                    _format_fill_history_price(item),
                    _format_fill_history_size_with_contracts(item, self._fill_history_instruments),
                    _format_fill_history_fee_cell(item, self._fill_history_usdt_prices),
                    _format_fill_history_pnl(item, self._fill_history_usdt_prices),
                    _format_fill_history_exec_type(item.exec_type),
                )
                self._set_table_row(table, row, values, left_align={2})
        finally:
            table.setSortingEnabled(sorting_enabled)
            if sorting_enabled and 0 <= sort_column < table.columnCount():
                table.sortItems(sort_column, sort_order)
        self._restore_table_selection(
            table,
            filtered,
            selected_key,
            lambda item: item.trade_id or item.order_id or "",
        )
        self._refresh_fill_history_detail()

    def _refresh_fill_history_detail(self) -> None:
        if not hasattr(self, "_fill_history_detail"):
            return
        row = self._fill_history_table.currentRow() if hasattr(self, "_fill_history_table") else -1
        if row < 0 or row >= len(self._visible_fill_history_items):
            if hasattr(self, "_fill_history_detail"):
                self._fill_history_detail.setPlainText("这里会显示选中历史成交的详情。")
            return
        item = self._visible_fill_history_items[row]
        text = _build_fill_history_detail_text(item, self._fill_history_instruments)
        self._fill_history_detail.setPlainText(
            "\n\n".join((text, json.dumps(item.raw, ensure_ascii=False, indent=2, sort_keys=True)))
        )

    def _filtered_position_history_items(self) -> list[OkxPositionHistoryItem]:
        inst_type = str(self._position_history_type_combo.currentData() or "").strip().upper()
        margin_mode = str(self._position_history_margin_combo.currentData() or "").strip().lower()
        asset_filter = self._position_history_asset_edit.text().strip().upper()
        expiry_filter = self._position_history_expiry_edit.text().strip().upper()
        keyword = self._position_history_keyword_edit.text().strip().upper()
        start_date = self._parse_history_date(self._position_history_range_start_edit.text())
        end_date = self._parse_history_date(self._position_history_range_end_edit.text(), end_of_day=True)
        result: list[OkxPositionHistoryItem] = []
        for item in self._position_history_items:
            if not _inst_type_filter_matches(item.inst_type, inst_type):
                continue
            if margin_mode and (item.mgn_mode or "").strip().lower() != margin_mode:
                continue
            inst_id = (item.inst_id or "").strip().upper()
            if asset_filter and not inst_id.startswith(asset_filter + "-"):
                continue
            if expiry_filter and not _history_expiry_filter_matches(inst_id, expiry_filter):
                continue
            if keyword:
                haystack = " ".join(
                    (
                        inst_id,
                        item.inst_type or "",
                        item.mgn_mode or "",
                        item.pos_side or "",
                        item.direction or "",
                        self._position_history_note_text(item),
                    )
                ).upper()
                if keyword not in haystack:
                    continue
            if item.update_time is not None:
                if start_date is not None and item.update_time < start_date:
                    continue
                if end_date is not None and item.update_time > end_date:
                    continue
            result.append(item)
        return result

    def _render_position_history_table(self) -> None:
        if not hasattr(self, "_position_history_table"):
            return
        self._position_history_table.setHorizontalHeaderItem(13, QTableWidgetItem("\u5df2\u5b9e\u73b0\u6536\u76ca"))
        filtered = self._filtered_position_history_items()
        selected_key = ""
        row = self._position_history_table.currentRow()
        if row >= 0 and self._position_history_table.item(row, 0) is not None:
            selected_key = str(self._position_history_table.item(row, 0).data(Qt.ItemDataRole.UserRole) or "")
        if not selected_key and 0 <= row < len(self._visible_position_history_items):
            selected_key = self._position_history_row_key(self._visible_position_history_items[row])
        self._visible_position_history_items = filtered
        all_keys = {self._position_history_row_key(item) for item in self._position_history_items}
        self._selected_position_history_keys.intersection_update(all_keys)
        self._update_position_history_summary(filtered)
        sorting_enabled = self._position_history_table.isSortingEnabled()
        self._position_history_table.setSortingEnabled(False)
        self._position_history_check_state_updating = True
        self._position_history_table.setRowCount(len(filtered))
        for row, item in enumerate(filtered):
            values = (
                "",
                _format_okx_ms_timestamp(item.update_time),
                _position_history_open_time_text(item),
                _position_history_holding_time_text(item),
                item.inst_id or "-",
                _format_margin_mode(item.mgn_mode or ""),
                _format_history_side(None, item.pos_side or item.direction),
                _format_position_history_trade_side(item),
                _format_position_history_price(
                    item.open_avg_price,
                    item.inst_id,
                    item.inst_type,
                    instrument=self._position_history_instruments.get(item.inst_id),
                    usdt_prices=self._position_history_usdt_prices,
                ),
                _format_position_history_price(
                    item.close_avg_price,
                    item.inst_id,
                    item.inst_type,
                    instrument=self._position_history_instruments.get(item.inst_id),
                    usdt_prices=self._position_history_usdt_prices,
                ),
                _position_history_raw_size_text(item, self._position_history_instruments, "openMaxPos", "maxPos", "openPos"),
                _position_history_raw_size_text(item, self._position_history_instruments, "closeTotalPos", "closePos", "closeSz"),
                _format_position_history_fee_cell(item, self._position_history_usdt_prices),
                _format_position_history_pnl(
                    item.realized_pnl,
                    item,
                    with_sign=True,
                    usdt_prices=self._position_history_usdt_prices,
                ),
                _position_history_status_text(item),
                _format_position_note_summary(self._position_history_note_text(item)),
            )
            self._set_table_row(self._position_history_table, row, values, left_align={4, 15})
            row_key = self._position_history_row_key(item)
            checkbox_item = QTableWidgetItem()
            checkbox_item.setFlags(
                Qt.ItemFlag.ItemIsEnabled
                | Qt.ItemFlag.ItemIsSelectable
                | Qt.ItemFlag.ItemIsUserCheckable
            )
            checkbox_item.setCheckState(
                Qt.CheckState.Checked if row_key in self._selected_position_history_keys else Qt.CheckState.Unchecked
            )
            checkbox_item.setData(Qt.ItemDataRole.UserRole, row_key)
            checkbox_item.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
            self._position_history_table.setItem(row, 0, checkbox_item)
            holding_item = self._position_history_table.item(row, 3)
            if holding_item is not None:
                holding_item = _HoldingTimeTableWidgetItem(
                    holding_item.text(),
                    _position_history_holding_hours(item),
                )
                holding_item.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
                self._position_history_table.setItem(row, 3, holding_item)
            pnl_item = self._position_history_table.item(row, 13)
            if pnl_item is not None:
                pnl_sort_value = _position_history_pnl_sort_value(item, self._position_history_usdt_prices)
                pnl_item = _PositionHistoryPnlTableWidgetItem(pnl_item.text(), pnl_sort_value)
                pnl_item.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
                if pnl_sort_value is not None:
                    pnl_item.setForeground(
                        QColor(
                            "#13803d"
                            if pnl_sort_value > 0
                            else "#c23b3b"
                            if pnl_sort_value < 0
                            else "#1f2937"
                        )
                    )
                self._position_history_table.setItem(row, 13, pnl_item)
        self._position_history_check_state_updating = False
        self._position_history_table.setSortingEnabled(sorting_enabled)
        self._restore_table_selection(
            self._position_history_table,
            filtered,
            selected_key,
            self._position_history_row_key,
        )

    @Slot(QTableWidgetItem)
    def _on_position_history_checkbox_changed(self, table_item: QTableWidgetItem) -> None:
        if self._position_history_check_state_updating or table_item.column() != 0:
            return
        row_key = str(table_item.data(Qt.ItemDataRole.UserRole) or "").strip()
        if not row_key:
            return
        if table_item.checkState() == Qt.CheckState.Checked:
            self._selected_position_history_keys.add(row_key)
        else:
            self._selected_position_history_keys.discard(row_key)
        self._update_position_history_summary(self._visible_position_history_items)

    def _select_visible_position_history_items(self) -> None:
        self._selected_position_history_keys.update(
            self._position_history_row_key(item) for item in self._visible_position_history_items
        )
        self._render_position_history_table()

    def _clear_selected_position_history_items(self) -> None:
        if not self._selected_position_history_keys:
            return
        self._selected_position_history_keys.clear()
        self._render_position_history_table()

    def _update_position_history_summary(self, filtered: list[OkxPositionHistoryItem]) -> None:
        filtered_stats = _format_position_history_filter_stats(
            list(enumerate(filtered)),
            self._position_history_usdt_prices,
        )
        selected_items = [
            item for item in self._position_history_items
            if self._position_history_row_key(item) in self._selected_position_history_keys
        ]
        selected_stats = _format_position_history_filter_stats(
            list(enumerate(selected_items)),
            self._position_history_usdt_prices,
        )
        self._position_history_summary_label.setText(
            "\n".join(
                (
                    f"历史仓位：{len(self._position_history_items)} 条 | 最近同步：{self._position_history_last_sync_text} | 当前显示：{len(filtered)}/{len(self._position_history_items)}",
                    f"筛选统计：{filtered_stats}",
                    f"选中统计：已选 {len(selected_items)} 笔 | {selected_stats}" if selected_items else "选中统计：未勾选历史仓位。",
                )
            )
        )

    def _refresh_position_history_detail(self) -> None:
        if not hasattr(self, "_position_history_detail"):
            return
        item = self._selected_position_history_item()
        if item is None:
            if hasattr(self, "_position_history_detail"):
                self._position_history_detail.setPlainText("这里会显示选中历史仓位的详情。")
            return
        self._position_history_detail.setPlainText(
            _build_position_history_detail_text(
                item,
                self._position_history_usdt_prices,
                self._position_history_instruments,
                note=self._position_history_note_text(item),
            )
        )

    def sync_and_export_all_local_fill_history(self) -> None:
        """Refresh recent fills first, then export the complete local fill cache."""
        if self._fill_export_sync_in_progress:
            return
        if not self._ensure_runtime_ready(force_unlock=True):
            self.export_all_local_fill_history()
            return
        self._fill_export_sync_in_progress = True
        self._fill_export_waiting_for_other_sync = False
        self._fill_export_sync_started_at = time.monotonic()
        self._fill_export_pending_sources = {"fills", "orders"}
        self._fill_export_progress_timer.start()
        if hasattr(self, "_fill_export_button"):
            self._fill_export_button.setEnabled(False)
            self._fill_export_button.setText("同步中：成交 0 秒")
        if hasattr(self, "_fill_history_summary_label"):
            self._fill_history_summary_label.setText("正在同步最新成交，完成后自动打开导出窗口；按钮会显示已耗时秒数...")
        self._update_fill_export_progress_text()
        accepted = self._request_history_sync(sources=("fills", "orders"), deep=False)
        if not accepted:
            if self._history_sync_manager.is_running(
                profile_name=str(self._last_profile_name or "").strip(),
                environment=self._note_environment(),
            ):
                self._fill_export_waiting_for_other_sync = True
                if hasattr(self, "_fill_history_summary_label"):
                    self._fill_history_summary_label.setText("已有后台同步任务，完成后自动开始深度同步...")
            else:
                self._mark_fill_export_source_finished("fills")
                self._mark_fill_export_source_finished("orders")

    def _on_shared_order_refresh_finished_for_export(self, profile_name: str, environment: str) -> None:
        if profile_name != str(self._last_profile_name or "").strip():
            return
        if environment != self._note_environment():
            return
        self._mark_fill_export_source_finished("orders")

    def _refresh_current_orders(self) -> None:
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        self._current_orders_refresh_label.setText("正在核对交易所委托…")
        self._current_orders_refresh_label.show()
        self._shared_order_store.request_refresh(
            runtime=self._runtime, profile_name=self._last_profile_name, include_history=False,
        )

    @Slot(str, str, str)
    def _show_current_orders_refresh_result(self, profile_name: str, environment: str, message: str) -> None:
        if profile_name != str(self._last_profile_name or "").strip() or environment != self._note_environment():
            return
        label = self._current_orders_refresh_label
        label.setText("有委托未能核对，已保留该范围的记录" if message else "")
        label.setToolTip(message)
        label.setVisible(bool(message))

    def _on_shared_order_refresh_failed_for_export(
        self,
        profile_name: str,
        environment: str,
        message: str,
    ) -> None:
        if not self._fill_export_sync_in_progress:
            return
        if profile_name != str(self._last_profile_name or "").strip():
            return
        if environment != self._note_environment():
            return
        if "orders" not in self._fill_export_pending_sources:
            return
        if hasattr(self, "_fill_history_summary_label"):
            self._fill_history_summary_label.setText(
                f"历史委托同步失败，将使用本地已保存委托继续导出：{message}"
            )

    def _update_fill_export_progress_text(self) -> None:
        if not self._fill_export_sync_in_progress:
            return
        elapsed = max(0, int(time.monotonic() - self._fill_export_sync_started_at))
        if "fills" in self._fill_export_pending_sources:
            phase = "成交"
        elif "orders" in self._fill_export_pending_sources:
            phase = "委托"
        else:
            phase = "整理"
        button = getattr(self, "_fill_export_button", None)
        if button is not None:
            button.setText(f"同步中：{phase} {elapsed} 秒")

    def _mark_fill_export_source_finished(self, source: str) -> None:
        if not self._fill_export_sync_in_progress:
            return
        self._fill_export_pending_sources.discard(source)
        if self._fill_export_pending_sources:
            if source == "fills" and "orders" in self._fill_export_pending_sources:
                if hasattr(self, "_fill_history_summary_label"):
                    self._fill_history_summary_label.setText("最新成交已同步，正在同步历史委托，请稍候...")
            self._update_fill_export_progress_text()
            return
        self._fill_export_sync_in_progress = False
        self._fill_export_waiting_for_other_sync = False
        self._fill_export_sync_started_at = 0.0
        self._fill_export_progress_timer.stop()
        if hasattr(self, "_fill_export_button"):
            self._fill_export_button.setEnabled(True)
            self._fill_export_button.setText("同步并导出复盘成交（推荐）")
        QTimer.singleShot(0, self.export_all_local_fill_history)

    def sync_and_export_position_history(self, *, all_local: bool) -> None:
        """Refresh recent closed positions before opening the CSV save dialog."""
        if self._pending_position_export_mode is not None:
            return
        if not self._ensure_runtime_ready(force_unlock=True):
            self.export_filtered_position_history(all_local=all_local)
            return
        self._pending_position_export_mode = "all" if all_local else "filtered"
        self._position_export_waiting_for_other_sync = False
        for button_name in ("_position_export_filtered_button", "_position_export_all_button"):
            button = getattr(self, button_name, None)
            if button is not None:
                button.setEnabled(False)
        if hasattr(self, "_position_export_all_button"):
            self._position_export_all_button.setText("正在同步最新仓位...")
        if hasattr(self, "_position_history_summary_label"):
            self._position_history_summary_label.setText("正在同步最新历史仓位，完成后自动打开导出窗口...")
        accepted = self._request_history_sync(sources=("positions",), deep=False)
        if not accepted:
            if self._history_sync_manager.is_running(
                profile_name=str(self._last_profile_name or "").strip(),
                environment=self._note_environment(),
            ):
                self._position_export_waiting_for_other_sync = True
                if hasattr(self, "_position_history_summary_label"):
                    self._position_history_summary_label.setText("已有后台同步任务，完成后自动开始历史仓位深度同步...")
            else:
                self._finish_position_export_sync()

    @Slot()
    def _finish_position_export_sync(self) -> None:
        mode = self._pending_position_export_mode
        if mode is None:
            return
        self._pending_position_export_mode = None
        self._position_export_waiting_for_other_sync = False
        for button_name in ("_position_export_filtered_button", "_position_export_all_button"):
            button = getattr(self, button_name, None)
            if button is not None:
                button.setEnabled(True)
        if hasattr(self, "_position_export_all_button"):
            self._position_export_all_button.setText("同步并导出全部仓位")
        QTimer.singleShot(
            0,
            lambda mode=mode: self.export_filtered_position_history(all_local=mode == "all"),
        )

    def export_filtered_position_history(self, *, all_local: bool = False) -> None:
        """Export filtered positions, or every locally cached position when requested."""
        filtered = (
            load_local_position_history_all(
                str(self._last_profile_name or "").strip(),
                self._note_environment(),
            )
            if all_local
            else self._filtered_position_history_items()
        )
        if not filtered:
            QMessageBox.information(self, "导出历史仓位", "当前筛选没有可导出的历史仓位。")
            return

        export_label = "全部本地历史仓位" if all_local else "历史仓位筛选结果"
        filename_label = "全部本地" if all_local else "筛选结果"
        default_name = f"历史仓位_{filename_label}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        target, _ = QFileDialog.getSaveFileName(
            self,
            f"导出{export_label}",
            default_name,
            "CSV 文件 (*.csv)",
        )
        if not target:
            return
        if not target.lower().endswith(".csv"):
            target += ".csv"

        def raw_value(raw: dict[str, object], *keys: str) -> str:
            for key in keys:
                value = raw.get(key)
                if value is not None and str(value).strip() != "":
                    return str(value)
            return ""

        def decimal_text(value: Decimal | None) -> str:
            return "" if value is None else str(value)

        headers = (
            "平仓时间",
            "开仓时间",
            "持仓时间",
            "类型",
            "合约",
            "保证金模式",
            "持仓模式",
            "交易方向",
            "开仓均价",
            "平仓均价",
            "最大持仓（币/张）",
            "已平仓（币/张）",
            "手续费",
            "盈亏",
            "仓位状态",
            "备注",
            "开仓时间戳_ms",
            "平仓时间戳_ms",
            "更新时间戳_ms",
            "开仓均价_raw",
            "平仓均价_raw",
            "平仓数量_raw",
            "pnl_raw",
            "realized_pnl_raw",
            "settle_pnl_raw",
            "fee_raw",
            "fee_currency",
            "funding_fee_raw",
            "raw_json",
        )
        rows: list[list[str]] = []
        for item in filtered:
            raw = item.raw if isinstance(item.raw, dict) else {}
            opened_at = _position_kline_timestamp(
                raw.get("openTime"),
                raw.get("openTs"),
                raw.get("cTime"),
                raw.get("createdTime"),
            )
            closed_at = _position_kline_timestamp(
                raw.get("closeTime"),
                raw.get("closeTs"),
                raw.get("uTime"),
                raw.get("updateTime"),
                item.update_time,
            )
            rows.append(
                [
                    _format_okx_ms_timestamp(item.update_time),
                    _position_history_open_time_text(item),
                    _position_history_holding_time_text(item),
                    item.inst_type or "-",
                    item.inst_id or "-",
                    _format_margin_mode(item.mgn_mode or ""),
                    _format_history_side(None, item.pos_side or item.direction),
                    _format_position_history_trade_side(item),
                    _format_position_history_price(
                        item.open_avg_price,
                        item.inst_id,
                        item.inst_type,
                        instrument=self._position_history_instruments.get(item.inst_id),
                        usdt_prices=self._position_history_usdt_prices,
                    ),
                    _format_position_history_price(
                        item.close_avg_price,
                        item.inst_id,
                        item.inst_type,
                        instrument=self._position_history_instruments.get(item.inst_id),
                        usdt_prices=self._position_history_usdt_prices,
                    ),
                    _position_history_raw_size_text(item, self._position_history_instruments, "openMaxPos", "maxPos", "openPos"),
                    _position_history_raw_size_text(item, self._position_history_instruments, "closeTotalPos", "closePos", "closeSz"),
                    _format_position_history_fee_cell(item, self._position_history_usdt_prices),
                    _format_position_history_pnl(
                        item.realized_pnl,
                        item,
                        with_sign=True,
                        usdt_prices=self._position_history_usdt_prices,
                    ),
                    _position_history_status_text(item),
                    _normalize_position_note_text(self._position_history_note_text(item)),
                    str(opened_at or ""),
                    str(closed_at or ""),
                    str(item.update_time or ""),
                    decimal_text(item.open_avg_price),
                    decimal_text(item.close_avg_price),
                    raw_value(raw, "closeTotalPos", "closePos", "closeSz"),
                    decimal_text(item.pnl),
                    decimal_text(item.realized_pnl),
                    decimal_text(item.settle_pnl),
                    decimal_text(item.fee),
                    item.fee_currency or "",
                    decimal_text(item.funding_fee),
                    json.dumps(raw, ensure_ascii=False, sort_keys=True),
                ]
            )

        try:
            with open(target, "w", encoding="utf-8-sig", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(headers)
                writer.writerows(rows)
        except OSError as exc:
            QMessageBox.critical(self, "导出失败", f"无法写入 CSV 文件：{exc}")
            return
        QMessageBox.information(self, "导出成功", f"已导出 {len(rows)} 条{export_label}：\n{target}")

    def export_all_local_position_history(self) -> None:
        self.export_filtered_position_history(all_local=True)

    def export_all_local_fill_history(self) -> None:
        """Export every locally cached fill row, including rows beyond the page limit."""
        profile_name = str(self._last_profile_name or "").strip()
        if not profile_name:
            QMessageBox.information(self, "导出历史成交", "当前没有可用的本地账户配置。")
            return
        items = load_local_fill_history(profile_name, self._note_environment())
        if not items:
            QMessageBox.information(self, "导出历史成交", "本地缓存中没有可导出的历史成交。")
            return
        orders_by_id: dict[str, OkxTradeOrderItem] = {}
        for order in load_local_order_history(profile_name, self._note_environment()):
            order_id = str(order.order_id or "").strip()
            if order_id:
                orders_by_id.setdefault(order_id, order)
        filled_by_order: dict[str, Decimal] = {}
        for item in items:
            order_id = str(item.order_id or "").strip()
            if order_id and item.fill_size is not None:
                filled_by_order[order_id] = filled_by_order.get(order_id, Decimal("0")) + abs(item.fill_size)
        current_position_by_inst: dict[str, list[str]] = {}
        for position in self._raw_positions:
            if position.position == 0:
                continue
            summary = " | ".join(
                (
                    f"方向={position.pos_side or 'net'}",
                    f"持仓={position.position}",
                    f"均价={position.avg_price if position.avg_price is not None else ''}",
                    f"标记价={position.mark_price if position.mark_price is not None else ''}",
                    f"未实现盈亏={position.unrealized_pnl if position.unrealized_pnl is not None else ''}",
                )
            )
            current_position_by_inst.setdefault(position.inst_id, []).append(summary)
        exported_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        environment = self._note_environment()

        default_name = f"交易复盘_成交明细_{profile_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        target, _ = QFileDialog.getSaveFileName(
            self,
            "导出 ChatGPT 复盘成交数据",
            default_name,
            "CSV 文件 (*.csv)",
        )
        if not target:
            return
        if not target.lower().endswith(".csv"):
            target += ".csv"

        def raw_value(raw: dict[str, object], *keys: str) -> str:
            for key in keys:
                value = raw.get(key)
                if value is not None and str(value).strip() != "":
                    return str(value)
            return ""

        def decimal_text(value: Decimal | None) -> str:
            return "" if value is None else str(value)

        headers = (
            "导出时间",
            "API账户",
            "环境",
            "成交时间",
            "成交时间戳_ms",
            "类型",
            "合约",
            "方向",
            "持仓方向",
            "成交价",
            "成交量（币/张）",
            "手续费",
            "已实现盈亏",
            "成交类型",
            "订单ID",
            "成交ID",
            "关联委托状态",
            "原委托量_raw",
            "累计成交量_raw",
            "未成交撤销量_raw",
            "部分成交后撤单",
            "委托类型",
            "委托来源",
            "客户订单ID",
            "当前仍有持仓",
            "当前持仓快照",
            "成交价_raw",
            "成交量_raw",
            "手续费_raw",
            "手续费币种",
            "盈亏_raw",
            "raw_json",
        )
        rows: list[list[str]] = []
        for item in items:
            raw = item.raw if isinstance(item.raw, dict) else {}
            order_id = str(item.order_id or raw_value(raw, "ordId", "orderId")).strip()
            order = orders_by_id.get(order_id)
            order_size = order.size if order is not None else None
            cumulative_fill = (
                order.filled_size
                if order is not None and order.filled_size is not None
                else filled_by_order.get(order_id)
            )
            order_state = str(order.state or "").strip().lower() if order is not None else ""
            current_position_summary = " || ".join(current_position_by_inst.get(item.inst_id, ()))
            canceled_remainder: Decimal | None = None
            partial_cancel = "否"
            if order_state in {"canceled", "mmp_canceled"} and order_size is not None:
                resolved_fill = cumulative_fill or Decimal("0")
                canceled_remainder = max(abs(order_size) - abs(resolved_fill), Decimal("0"))
                if resolved_fill > 0 and canceled_remainder > 0:
                    partial_cancel = "是"
            order_type = (order.ord_type or "") if order is not None else ""
            order_source = (order.source_label or order.source_kind or "") if order is not None else ""
            client_order_id = (
                order.client_order_id or order.algo_client_order_id or ""
                if order is not None
                else ""
            )
            rows.append(
                [
                    exported_at,
                    profile_name,
                    environment,
                    _format_okx_ms_timestamp(item.fill_time),
                    str(item.fill_time or ""),
                    item.inst_type or "-",
                    item.inst_id or "-",
                    _format_history_side(item.side, item.pos_side),
                    item.pos_side or "",
                    _format_fill_history_price(item),
                    _format_fill_history_size_with_contracts(item, self._fill_history_instruments),
                    _format_fill_history_fee_cell(item, self._fill_history_usdt_prices),
                    _format_fill_history_pnl(item, self._fill_history_usdt_prices),
                    _format_fill_history_exec_type(item.exec_type),
                    order_id,
                    item.trade_id or raw_value(raw, "tradeId"),
                    order_state,
                    decimal_text(order_size),
                    decimal_text(cumulative_fill),
                    decimal_text(canceled_remainder),
                    partial_cancel,
                    order_type,
                    order_source,
                    client_order_id,
                    "是" if current_position_summary else "否",
                    current_position_summary,
                    decimal_text(item.fill_price),
                    decimal_text(item.fill_size),
                    decimal_text(item.fill_fee),
                    item.fee_currency or raw_value(raw, "feeCcy", "fillFeeCcy"),
                    decimal_text(item.pnl),
                    json.dumps(raw, ensure_ascii=False, sort_keys=True),
                ]
            )

        try:
            with open(target, "w", encoding="utf-8-sig", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(headers)
                writer.writerows(rows)
        except OSError as exc:
            QMessageBox.critical(self, "导出失败", f"无法写入 CSV 文件：{exc}")
            return
        QMessageBox.information(
            self,
            "导出成功",
            f"已导出 {len(rows)} 条复盘成交记录（含委托状态和当前持仓快照）：\n{target}",
        )

    def _selected_position_history_item(self) -> OkxPositionHistoryItem | None:
        row = self._position_history_table.currentRow() if hasattr(self, "_position_history_table") else -1
        return self._position_history_item_for_table_row(row)

    def _position_history_item_for_table_row(self, row: int) -> OkxPositionHistoryItem | None:
        if row < 0 or not hasattr(self, "_position_history_table"):
            return None
        checkbox_item = self._position_history_table.item(row, 0)
        row_key = str(checkbox_item.data(Qt.ItemDataRole.UserRole) or "").strip() if checkbox_item else ""
        if row_key:
            return next(
                (item for item in self._visible_position_history_items if self._position_history_row_key(item) == row_key),
                None,
            )
        if row < len(self._visible_position_history_items):
            return self._visible_position_history_items[row]
        return None

    def edit_selected_position_history_note(self) -> None:
        item = self._selected_position_history_item()
        if item is None:
            QMessageBox.information(self, "编辑备注", "请先选择一条历史仓位。")
            return
        dialog = NoteEditorDialog(
            title="编辑历史仓位备注",
            prompt=f"为 {item.inst_id} 填写备注。留空后保存会清空历史仓位备注。",
            initial_value=self._position_history_note_text(item),
            parent=self,
        )
        if dialog.exec() != QDialog.DialogCode.Accepted:
            return
        record_key = _position_history_note_key(self._last_profile_name, self._note_environment(), item)
        if dialog.result_text:
            record = _build_history_position_note_record(
                profile_name=self._last_profile_name,
                environment=self._note_environment(),
                item=item,
                note=dialog.result_text,
                now_ms=int(time.time() * 1000),
                previous=self._history_notes.get(record_key),
            )
            if record is not None:
                self._history_notes[record_key] = record
        else:
            self._history_notes.pop(record_key, None)
        self._save_position_notes()
        self._render_position_history_table()

    @Slot(str)
    def _set_order_history_status(self, text: str) -> None:
        if hasattr(self, "_order_history_summary_label"):
            self._order_history_summary_label.setText(text)

    @Slot(str)
    def _set_fill_history_status(self, text: str) -> None:
        if hasattr(self, "_fill_history_summary_label"):
            self._fill_history_summary_label.setText(text)
        self._update_fill_export_progress_text()

    @Slot(object)
    def _apply_orders(self, orders: object) -> None:
        self._orders = list(orders) if isinstance(orders, list) else []
        self._visible_orders = list(self._orders)
        self._refresh_current_orders_table()

    @Slot(object)
    def _apply_order_history_payload(self, payload: object) -> None:
        if not isinstance(payload, dict):
            return
        items = payload.get("items")
        prices = payload.get("usdt_prices")
        self._order_history_items = list(items) if isinstance(items, list) else []
        self._order_history_usdt_prices = dict(prices) if isinstance(prices, dict) else {}
        self._refresh_order_history_table()

    @Slot(object)
    def _apply_fill_history_payload(self, payload: object) -> None:
        if not isinstance(payload, dict):
            return
        items = payload.get("items")
        instruments = payload.get("instruments", self._fill_history_instruments)
        prices = payload.get("usdt_prices", self._fill_history_usdt_prices)
        next_items = list(items) if isinstance(items, list) else []
        next_instruments = dict(instruments) if isinstance(instruments, dict) else {}
        next_prices = dict(prices) if isinstance(prices, dict) else {}
        if any(item.inst_type == "OPTION" for item in self._visible_positions):
            # Sync may have added opening fills older than the history table's display limit.
            self._schedule_positions_tree_render()
        if (
            next_items == self._fill_history_items
            and next_instruments == self._fill_history_instruments
            and next_prices == self._fill_history_usdt_prices
        ):
            return
        self._fill_history_items = next_items
        self._fill_history_instruments = next_instruments
        self._fill_history_usdt_prices = next_prices
        self._refresh_fill_history_table()

    @Slot(object)
    def _apply_position_history_payload(self, payload: object) -> None:
        if not isinstance(payload, dict):
            return
        items = payload.get("items")
        instruments = payload.get("instruments", self._position_history_instruments)
        usdt_prices = payload.get("usdt_prices", self._position_history_usdt_prices)
        next_items = list(items) if isinstance(items, list) else []
        next_instruments = dict(instruments) if isinstance(instruments, dict) else {}
        next_prices = dict(usdt_prices) if isinstance(usdt_prices, dict) else {}
        notes_changed = False
        if self._last_profile_name:
            now_ms = int(time.time() * 1000)
            notes_changed = _inherit_position_history_notes(
                self._current_notes,
                self._history_notes,
                profile_name=self._last_profile_name,
                environment=self._note_environment(),
                position_history=next_items,
                now_ms=now_ms,
            )
            notes_changed = _prune_closed_current_position_notes(
                self._current_notes,
                self._history_notes,
                profile_name=self._last_profile_name,
                environment=self._note_environment(),
            ) or notes_changed
            if notes_changed:
                self._save_position_notes()
        if (
            not notes_changed
            and next_items == self._position_history_items
            and next_instruments == self._position_history_instruments
            and next_prices == self._position_history_usdt_prices
        ):
            return
        self._position_history_items = next_items
        self._position_history_instruments = next_instruments
        self._position_history_usdt_prices = next_prices
        self._position_history_last_sync_text = time.strftime("%H:%M:%S")
        self._render_position_history_table()

    def _set_table_row(
        self,
        table: QTableWidget,
        row: int,
        values: tuple[str, ...],
        *,
        left_align: set[int] | None = None,
    ) -> None:
        left_align = left_align or set()
        for column, value in enumerate(values):
            cell = QTableWidgetItem(str(value))
            if column in left_align:
                cell.setTextAlignment(int(Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter))
            else:
                cell.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
            table.setItem(row, column, cell)

    def _update_table_row(
        self,
        table: QTableWidget,
        row: int,
        values: tuple[str, ...],
        *,
        left_align: set[int] | None = None,
    ) -> None:
        left_align = left_align or set()
        for column, value in enumerate(values):
            text = str(value)
            cell = table.item(row, column)
            if cell is None:
                cell = QTableWidgetItem(text)
                if column in left_align:
                    cell.setTextAlignment(int(Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter))
                else:
                    cell.setTextAlignment(int(Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignVCenter))
                table.setItem(row, column, cell)
            elif cell.text() != text:
                cell.setText(text)

    def _restore_table_selection(
        self,
        table: QTableWidget,
        items: list[object],
        selected_key: str,
        key_fn: Callable[[object], str],
    ) -> None:
        target_row = -1
        if selected_key:
            for index in range(table.rowCount()):
                cell = table.item(index, 0)
                if cell is not None and str(cell.data(Qt.ItemDataRole.UserRole) or "") == selected_key:
                    target_row = index
                    break
        if target_row < 0 and selected_key:
            for index, item in enumerate(items):
                if key_fn(item) == selected_key:
                    target_row = index
                    break
        elif items:
            target_row = 0
        if target_row >= 0:
            table.selectRow(target_row)

    def _position_history_row_key(self, item: OkxPositionHistoryItem) -> str:
        return "|".join(
            (
                str(item.update_time or ""),
                item.inst_id or "",
                item.pos_side or "",
                item.direction or "",
                str(item.close_size or ""),
            )
        )

    def _parse_history_date(self, raw: str, *, end_of_day: bool = False) -> int | None:
        text = raw.strip()
        if not text:
            return None
        try:
            normalized = text.replace("-", "").replace("/", "").replace(".", "")
            parsed = time.strptime(normalized, "%Y%m%d")
            base = int(time.mktime(parsed)) * 1000
            return base + (24 * 60 * 60 * 1000 - 1 if end_of_day else 0)
        except Exception:
            return None

    def _default_position_history_start_text(self) -> str:
        return "20260101"

    def _default_position_history_end_text(self) -> str:
        return datetime.now().strftime("%Y%m%d")

    @Slot()
    def _schedule_position_history_render(self) -> None:
        if self._position_history_filter_resetting:
            return
        if not hasattr(self, "_position_history_render_timer"):
            self._render_position_history_table()
            return
        self._position_history_render_timer.start(120)

    @Slot()
    def _force_position_history_render(self) -> None:
        if hasattr(self, "_position_history_render_timer") and self._position_history_render_timer.isActive():
            self._position_history_render_timer.stop()
        self._render_position_history_table()

    def refresh_view(self) -> None:
        if not self._ensure_runtime_ready(force_unlock=True):
            return
        self._status_badge.setText("正在刷新...")
        self._restart_live_feeds_for_manual_refresh()


_ACCOUNT_POSITIONS_HOME_ORIGINAL_INIT = AccountPositionsHomeWidget.__init__
_ACCOUNT_POSITIONS_HOME_ORIGINAL_APPLY_ORDERS = AccountPositionsHomeWidget._apply_orders
_ACCOUNT_POSITIONS_HOME_ORIGINAL_APPLY_ORDER_HISTORY_PAYLOAD = AccountPositionsHomeWidget._apply_order_history_payload


def _account_positions_home_shared_init(self: AccountPositionsHomeWidget, parent: QWidget | None = None) -> None:
    self._shared_order_store = get_shared_order_store()
    self._history_sync_manager = get_history_sync_manager()
    self._history_sync_manager.payload_ready.connect(self._on_history_sync_payload)
    self._history_sync_manager.status_changed.connect(self._on_history_sync_status)
    self._history_sync_manager.sync_failed.connect(self._on_history_sync_failed)
    self._history_sync_manager.sync_finished.connect(self._on_history_sync_finished)
    _ACCOUNT_POSITIONS_HOME_ORIGINAL_INIT(self, parent)
    self._shared_order_store.snapshot_changed.connect(self._apply_shared_order_snapshot)
    self._shared_order_store.current_refresh_result.connect(self._show_current_orders_refresh_result)
    self._shared_order_store.refresh_failed.connect(self._on_shared_order_refresh_failed_for_export)
    self._shared_order_store.refresh_finished.connect(self._on_shared_order_refresh_finished_for_export)
    runtime = getattr(self, "_runtime", None)
    profile_name = str(getattr(self, "_last_profile_name", "") or "").strip()
    environment = str(getattr(runtime, "environment", "") or "").strip()
    if profile_name:
        self._apply_shared_order_snapshot(
            profile_name,
            environment,
            self._shared_order_store.snapshot_for(profile_name=profile_name, environment=environment),
        )


def _account_positions_home_apply_orders(self: AccountPositionsHomeWidget, orders: object) -> None:
    shared_order_store = getattr(self, "_shared_order_store", None)
    runtime = getattr(self, "_runtime", None)
    profile_name = str(getattr(self, "_last_profile_name", "") or "").strip()
    environment = str(getattr(runtime, "environment", "") or "").strip()
    if runtime is None or not profile_name or shared_order_store is None or not isinstance(orders, list):
        _ACCOUNT_POSITIONS_HOME_ORIGINAL_APPLY_ORDERS(self, orders)
        return
    # Realtime snapshots are incremental and may be empty.  They must not
    # replace the complete pending-order snapshot held by the shared store.
    shared_order_store.publish_order_updates(
        profile_name=profile_name,
        environment=environment,
        orders=orders,
    )
    snapshot = shared_order_store.snapshot_for(profile_name=profile_name, environment=environment)
    if isinstance(snapshot, SharedOrderSnapshot):
        next_orders = list(snapshot.current_order_views)
        if next_orders != list(getattr(self, "_orders", [])):
            _ACCOUNT_POSITIONS_HOME_ORIGINAL_APPLY_ORDERS(self, next_orders)
    else:
        _ACCOUNT_POSITIONS_HOME_ORIGINAL_APPLY_ORDERS(self, orders)


def _account_positions_home_apply_order_history_payload(self: AccountPositionsHomeWidget, payload: object) -> None:
    if not isinstance(payload, dict):
        return
    items = payload.get("items")
    prices = payload.get("usdt_prices", getattr(self, "_order_history_usdt_prices", {}))
    next_items = list(items) if isinstance(items, list) else []
    next_prices = dict(prices) if isinstance(prices, dict) else {}
    if (
        next_items == list(getattr(self, "_order_history_items", []))
        and next_prices == dict(getattr(self, "_order_history_usdt_prices", {}))
    ):
        return
    _ACCOUNT_POSITIONS_HOME_ORIGINAL_APPLY_ORDER_HISTORY_PAYLOAD(self, payload)
    shared_order_store = getattr(self, "_shared_order_store", None)
    runtime = getattr(self, "_runtime", None)
    profile_name = str(getattr(self, "_last_profile_name", "") or "").strip()
    environment = str(getattr(runtime, "environment", "") or "").strip()
    if runtime is None or not profile_name or shared_order_store is None:
        return
    shared_order_store.publish_history_orders(
        profile_name=profile_name,
        environment=environment,
        orders=list(self._order_history_items),
        usdt_prices=dict(self._order_history_usdt_prices),
    )


def _account_positions_home_apply_shared_order_snapshot(
    self: AccountPositionsHomeWidget,
    profile_name: str,
    environment: str,
    snapshot: object,
) -> None:
    runtime = getattr(self, "_runtime", None)
    current_profile_name = str(getattr(self, "_last_profile_name", "") or "").strip()
    current_environment = str(getattr(runtime, "environment", "") or "").strip()
    if profile_name != current_profile_name or environment != current_environment:
        return
    if not isinstance(snapshot, SharedOrderSnapshot):
        return
    next_orders = list(snapshot.current_order_views)
    next_history_orders = list(snapshot.history_orders)
    next_history_prices = dict(snapshot.history_order_usdt_prices)
    current_changed = next_orders != list(getattr(self, "_orders", []))
    history_changed = (
        next_history_orders != list(getattr(self, "_order_history_items", []))
        or next_history_prices != dict(getattr(self, "_order_history_usdt_prices", {}))
    )
    if current_changed:
        self._orders = next_orders
        self._visible_orders = list(next_orders)
        self._refresh_current_orders_table()
    if history_changed:
        self._order_history_items = next_history_orders
        self._order_history_usdt_prices = next_history_prices
        self._refresh_order_history_table()


AccountPositionsHomeWidget.__init__ = _account_positions_home_shared_init
AccountPositionsHomeWidget._apply_orders = _account_positions_home_apply_orders
AccountPositionsHomeWidget._apply_order_history_payload = _account_positions_home_apply_order_history_payload
AccountPositionsHomeWidget._apply_shared_order_snapshot = _account_positions_home_apply_shared_order_snapshot
