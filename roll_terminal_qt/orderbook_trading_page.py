from __future__ import annotations

import time
from dataclasses import replace
from decimal import Decimal, InvalidOperation
from uuid import uuid4

from PySide6.QtCore import QThread, QTimer, Signal, Qt
from PySide6.QtGui import QColor, QBrush
from PySide6.QtWidgets import (
    QApplication,
    QComboBox, QFormLayout, QHBoxLayout, QHeaderView, QLabel, QLineEdit,
    QMessageBox, QPushButton, QSplitter, QTableWidget, QTableWidgetItem,
    QTabWidget, QVBoxLayout, QWidget,
)

from okx_quant.okx_client import OkxApiError, OkxRestClient
from okx_quant.pricing import format_decimal
from roll_terminal_qt.runtime import load_runtime
from roll_terminal_qt.smart_order_window import _shared_manager


def _coin_per_contract(instrument, reference_price: Decimal | None = None) -> tuple[Decimal, str]:
    """Return base-coin amount represented by one exchange order unit."""
    parts = instrument.inst_id.upper().split("-")
    base = parts[0]
    if instrument.inst_type == "SPOT":
        return Decimal("1"), base
    value, currency = instrument.ct_val, str(instrument.ct_val_ccy or "").upper()
    multiplier = instrument.ct_mult if instrument.ct_mult is not None else Decimal("1")
    if value is None or not value.is_finite() or value <= 0 or not multiplier.is_finite() or multiplier <= 0:
        raise ValueError("缺少有效合约面值，无法按币数换算。")
    if currency == base:
        return value * multiplier, base
    if instrument.inst_type in {"FUTURES", "SWAP"} and currency in {"USD", "USDT", "USDC"}:
        if reference_price is None or not reference_price.is_finite() or reference_price <= 0:
            raise ValueError("缺少有效参考价格，无法按币数换算。")
        return value * multiplier / reference_price, base
    raise ValueError("无法确认合约面值币种，不能按币数换算。")


def _coin_to_order_size(instrument, amount: Decimal, reference_price: Decimal | None = None) -> tuple[Decimal, str]:
    if not amount.is_finite() or amount <= 0:
        raise ValueError("数量必须是大于 0 的有效数字。")
    unit_amount, currency = _coin_per_contract(instrument, reference_price)
    size = amount / unit_amount
    lot, minimum = instrument.lot_size, instrument.min_size
    if not lot or not minimum or not lot.is_finite() or not minimum.is_finite() or lot <= 0 or minimum <= 0:
        raise ValueError("缺少有效的合约最小下单量或步长。")
    if size < minimum or size % lot != 0:
        raise ValueError(f"{format_decimal(amount)} {currency} 对应 {format_decimal(size)} 张，"
                         f"交易所要求最少 {format_decimal(minimum)} 张，步长 {format_decimal(lot)} 张。")
    return size, currency


class _RefreshWorker(QThread):
    ready = Signal(object)
    failed = Signal(str)

    def __init__(self, environment: str, inst_id: str, client: OkxRestClient) -> None:
        super().__init__()
        self.environment, self.inst_id, self.client = environment, inst_id, client

    def run(self) -> None:
        try:
            book = self.client.get_order_book(self.inst_id, depth=5)
            self.ready.emit(book)
        except Exception as exc:  # noqa: BLE001
            self.failed.emit(str(exc))


class _PrivateRefreshWorker(QThread):
    ready = Signal(object)
    failed = Signal(str)

    def __init__(self, runtime, instrument) -> None:  # noqa: ANN001
        super().__init__()
        self.runtime = runtime
        self.instrument = instrument

    def run(self) -> None:
        try:
            client = OkxRestClient()
            kind = self.instrument.inst_type
            positions = [] if kind == "SPOT" else client.get_positions(
                self.runtime.credentials, environment=self.runtime.environment, inst_type=kind,
            )
            orders = client.get_pending_orders(
                self.runtime.credentials, environment=self.runtime.environment,
                inst_types=(kind,), limit=100, include_algo=False,
            )
            self.ready.emit((positions, orders))
        except Exception as exc:  # noqa: BLE001
            self.failed.emit(str(exc))


class _SubmitWorker(QThread):
    done = Signal(str, str)

    def __init__(self, runtime, instrument, side: str, size: Decimal, price: Decimal) -> None:  # noqa: ANN001
        super().__init__()
        self.runtime, self.instrument = runtime, instrument
        self.side, self.size, self.price = side, size, price

    def run(self) -> None:
        try:
            client = OkxRestClient()
            manager = _shared_manager()
            kind = self.instrument.inst_type
            if kind not in {"SPOT", "SWAP", "FUTURES", "OPTION"}:
                raise ValueError("该产品不支持盘口委托。")
            runtime = self.runtime
            if kind != "SPOT":
                account = client.get_account_config(runtime.credentials, environment=runtime.environment)
                mode = {"net_mode": "net", "long_short_mode": "long_short"}.get(account.position_mode)
                if mode is None:
                    raise ValueError("未能确认交易所持仓模式。")
                runtime = replace(runtime, position_mode=mode)
            if kind == "OPTION":
                family = "-".join(self.instrument.inst_id.split("-")[:2])
                bands = client.get_option_tick_bands(family)
                band = next((b for b in bands if b.min_price <= self.price and (b.max_price is None or self.price < b.max_price)), None)
                if band is None or self.price % band.tick_size:
                    raise ValueError("价格不符合该期权报价档位。")
            if kind in {"SWAP", "FUTURES", "OPTION"} and (runtime.position_mode == "net" or kind == "OPTION"):
                positions = client.get_positions(runtime.credentials, environment=runtime.environment, inst_type=kind, prefer_cache=False)
                current = next((p for p in positions if p.inst_id == self.instrument.inst_id), None)
                if current is not None and current.position != 0:
                    if (self.side == "sell" and current.position > 0) or (self.side == "buy" and current.position < 0):
                        raise RuntimeError("净持仓模式下该方向会减少现有仓位。盘口页仅提交开仓单，已取消；请使用持仓管理中的平仓入口。")
            manager.validate_opening_capacity(instrument=self.instrument, runtime=runtime, side=self.side, size=self.size)
            config = manager._build_config(self.instrument.inst_id, runtime)
            client_id = "DB" + uuid4().hex[:30]
            try:
                result = client.place_simple_order(
                    runtime.credentials, config, inst_id=self.instrument.inst_id,
                    side=self.side, size=self.size, ord_type="limit", cl_ord_id=client_id,
                    pos_side=("long" if self.side == "buy" else "short") if kind in {"SWAP", "FUTURES"} and runtime.position_mode == "long_short" else None,
                    price=self.price, instrument=self.instrument,
                )
                if not result.ord_id:
                    raise RuntimeError("交易所没有返回委托编号")
            except Exception as exc:  # noqa: BLE001
                if isinstance(exc, OkxApiError) and exc.code and exc.code not in {"50004", "50011", "50013", "50026"}:
                    raise
                try:
                    result = client.get_order(runtime.credentials, config, inst_id=self.instrument.inst_id, cl_ord_id=client_id)
                    if not result.ord_id:
                        raise RuntimeError("交易所没有返回委托编号")
                except Exception:
                    self.done.emit("unknown", f"{self.instrument.inst_id} 委托结果待核实，客户单号 {client_id}。请在 OKX 核对后再下单。")
                    return
            self.done.emit("ok", str(result.ord_id))
        except Exception as exc:  # noqa: BLE001
            self.done.emit("error", str(exc))


class _InstrumentWorker(QThread):
    loaded = Signal(int, object)
    failed = Signal(int, str)

    def __init__(self, serial: int, inst_id: str) -> None:
        super().__init__()
        self.serial, self.inst_id = serial, inst_id

    def run(self) -> None:
        try:
            self.loaded.emit(self.serial, OkxRestClient().get_instrument(self.inst_id))
        except Exception as exc:  # noqa: BLE001
            self.failed.emit(self.serial, str(exc))


class OrderBookTradingPage(QWidget):
    """Focused five-level book and explicitly confirmed plain-limit ticket."""

    def __init__(self, profile_name: str = "", initial_inst_id: str = "BTC-USDT-SWAP", parent=None) -> None:  # noqa: ANN001
        super().__init__(parent)
        self._profile_name = str(profile_name or "").strip()
        self._runtime = None
        self._instrument = None
        self._client = OkxRestClient()
        self._worker = None
        self._refresh_queued = False
        self._private_worker = None
        self._instrument_worker = None
        self._instrument_worker_inst_id = ""
        self._queued_instrument = None
        self._refresh_serial = 0
        self._active = False
        self._last_private_refresh = 0.0
        self._private_retry_after = 0.0
        self._private_retry_delay = 15.0
        self._instrument_serial = 0
        self._submit_pending = False
        self._instrument_retry_after = 0.0
        self._positions = []
        self._pending_position = None
        self._orders = []
        self.setObjectName("OrderBookTradingPage")
        root = QVBoxLayout(self)
        header = QHBoxLayout()
        header.addWidget(QLabel("盘口交易"))
        self.context = QLabel("账户/环境未加载")
        header.addWidget(self.context, 1)
        self.inst = QLineEdit(initial_inst_id)
        self.inst.setPlaceholderText("输入 OKX instrument ID")
        header.addWidget(self.inst)
        load = QPushButton("加载合约")
        load.clicked.connect(self._load_instrument)
        header.addWidget(load)
        self._refresh_button = QPushButton("刷新盘口")
        self._refresh_button.clicked.connect(self.refresh)
        header.addWidget(self._refresh_button)
        root.addLayout(header)
        split = QSplitter(Qt.Orientation.Horizontal)
        root.addWidget(split, 1)
        book_panel = QWidget(); book_layout = QVBoxLayout(book_panel)
        self.book_status = QLabel("盘口等待刷新")
        self.spread_status = QLabel("买卖价差：等待数据")
        book_layout.addWidget(self.book_status)
        book_layout.addWidget(self.spread_status)
        self.book = QTableWidget(10, 3)
        self.book.setHorizontalHeaderLabels(["方向", "价格", "数量"])
        self.book.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.book.cellClicked.connect(self._book_clicked)
        book_layout.addWidget(self.book)
        split.addWidget(book_panel)
        ticket = QWidget(); form = QFormLayout(ticket)
        self.side = QComboBox(); self.side.addItem("买入", "buy"); self.side.addItem("卖出", "sell")
        self.size = QLineEdit(); self.price = QLineEdit()
        form.addRow("方向", self.side)
        self.size_label = QLabel("数量（币）")
        self.size_note = QLabel("张数：—")
        size_layout = QVBoxLayout()
        size_layout.addWidget(self.size)
        size_layout.addWidget(self.size_note)
        form.addRow(self.size_label, size_layout); form.addRow("限价", self.price)
        self.size.textChanged.connect(self._update_size_note)
        self.price.textChanged.connect(self._update_size_note)
        self._submit_button = QPushButton("确认并提交普通限价开仓单")
        self._submit_button.clicked.connect(self._confirm_submit)
        form.addRow(self._submit_button)
        self.account_status = QLabel("账户数据等待刷新")
        self.positions_table = QTableWidget(0, 4)
        self.positions_table.setHorizontalHeaderLabels(["持仓方向", "数量", "均价", "未实现盈亏"])
        self.positions_table.cellDoubleClicked.connect(self._position_quantity_double_clicked)
        self.orders_table = QTableWidget(0, 4)
        self.orders_table.setHorizontalHeaderLabels(["方向", "类型", "价格", "数量/状态"])
        for table in (self.positions_table, self.orders_table):
            table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        self.account_tabs = QTabWidget()
        self.account_tabs.addTab(self.positions_table, "持仓")
        self.account_tabs.addTab(self.orders_table, "当前委托")
        form.addRow(self.account_status)
        form.addRow(self.account_tabs)
        split.addWidget(ticket); split.setSizes([600, 420])
        self._timer = QTimer(self); self._timer.setInterval(1000); self._timer.timeout.connect(self.refresh)
        app = QApplication.instance()
        if app is not None:
            app.applicationStateChanged.connect(self._on_application_state_changed)

    def apply_workspace_profile(self, profile_name: str) -> None:
        new_profile = str(profile_name or "").strip()
        if new_profile != self._profile_name:
            self._positions, self._orders = [], []
            self._pending_position = None
            self._private_retry_after = 0.0
            self._refresh_serial += 1
            self.book.setRowCount(0)
            self.size.clear()
            self.price.clear()
            self.spread_status.setText("买卖价差：等待数据")
            self.account_status.setText("账户已切换，等待新账户数据")
            self._render_account_status()
        self._profile_name = new_profile
        self._runtime = load_runtime(self._profile_name) if self._profile_name else None
        self._private_retry_after = 0.0
        self._positions, self._orders = [], []
        self.refresh()

    def set_page_active(self, active: bool) -> None:
        self._active = bool(active)
        app = QApplication.instance()
        if active and (app is None or app.applicationState() == Qt.ApplicationState.ApplicationActive):
            self._timer.start(); self.refresh()
        else:
            self._timer.stop()
            self._refresh_serial += 1

    def _on_application_state_changed(self, state) -> None:  # noqa: ANN001
        if state == Qt.ApplicationState.ApplicationActive and self._active and not self.isMinimized():
            self._timer.start()
            QTimer.singleShot(0, self.refresh)
        else:
            self._timer.stop()

    def _load_instrument(self) -> None:
        inst_id = self.inst.text().strip().upper()
        if not inst_id:
            return
        if self._instrument_worker is not None and inst_id == self._instrument_worker_inst_id:
            return
        self._instrument_serial += 1
        serial = self._instrument_serial
        if inst_id != getattr(self._instrument, "inst_id", ""):
            self._instrument = None
            self.size.clear()
            self.price.clear()
            self.size_label.setText("数量（币）")
            self.size_note.setText("张数：—")
            self._private_retry_after = 0.0
            self.book.setRowCount(0)
            self.spread_status.setText("买卖价差：等待数据")
            self._positions, self._orders = [], []
            self._render_account_status()
            self._refresh_serial += 1
        if self._instrument_worker is not None:
            self._queued_instrument = (serial, inst_id)
            return
        self._start_instrument_load(serial, inst_id)

    def _start_instrument_load(self, serial: int, inst_id: str) -> None:
        if serial != self._instrument_serial:
            return
        self._instrument_worker_inst_id = inst_id
        self._instrument_worker = _InstrumentWorker(serial, inst_id)
        self._instrument_worker.loaded.connect(self._instrument_loaded)
        self._instrument_worker.failed.connect(self._instrument_load_failed)
        self._instrument_worker.finished.connect(self._instrument_worker_finished)
        self._instrument_worker.start()

    def open_instrument(self, inst_id: str) -> None:
        self._pending_position = None
        self.inst.setText(str(inst_id or "").strip().upper())
        self._instrument_retry_after = 0.0
        self._load_instrument()

    def open_position(self, position) -> None:
        inst_id = str(getattr(position, "inst_id", "") or "").strip().upper()
        if not inst_id:
            return
        self.inst.setText(inst_id)
        self._instrument_retry_after = 0.0
        self._load_instrument()
        if getattr(self._instrument, "inst_id", "") == inst_id:
            self._positions = [position]
            self._render_account_status()
            self.account_status.setText(f"{inst_id} · 已带入选中持仓，正在核对账户数据")
            self._private_retry_after = 0.0
            self.refresh()
        else:
            self._pending_position = position

    def _instrument_worker_finished(self) -> None:
        self._instrument_worker = None
        self._instrument_worker_inst_id = ""
        queued = self._queued_instrument
        self._queued_instrument = None
        if queued is not None:
            self._start_instrument_load(*queued)

    def _instrument_loaded(self, serial: int, instrument) -> None:  # noqa: ANN001
        if serial != self._instrument_serial or instrument.inst_id != self.inst.text().strip().upper():
            return
        self._instrument = instrument
        self.inst.setText(instrument.inst_id)
        self.size_label.setText(f"数量（{instrument.inst_id.split('-')[0]}）")
        self._update_size_note()
        position = self._pending_position
        self._pending_position = None
        if position is not None and getattr(position, "inst_id", "") == instrument.inst_id:
            self._positions = [position]
            self._render_account_status()
            self.account_status.setText(f"{instrument.inst_id} · 已带入选中持仓，正在核对账户数据")
            self._private_retry_after = 0.0
        self.refresh()

    def _instrument_load_failed(self, serial: int, message: str) -> None:
        if serial == self._instrument_serial:
            self._instrument_retry_after = time.monotonic() + 10
            self.book_status.setText(f"合约读取失败：{message}")

    def refresh(self) -> None:
        app = QApplication.instance()
        if (not self._active or not self.isVisible() or self.window().isMinimized()
                or (app is not None and app.applicationState() != Qt.ApplicationState.ApplicationActive)
                ):
            return
        if self._worker is not None:
            self._refresh_queued = True
            return
        if self._runtime is None and self._profile_name:
            self._runtime = load_runtime(self._profile_name)
        environment = str(getattr(self._runtime, "environment", "live") or "live")
        if self._instrument is None:
            if time.monotonic() >= self._instrument_retry_after:
                self._load_instrument()
            return
        self.context.setText(f"{self._profile_name or '公开行情'} · {environment} · {self._instrument.inst_id}")
        now = time.monotonic()
        refresh_private = self._runtime is not None and now >= self._private_retry_after
        self._refresh_serial += 1
        serial = self._refresh_serial
        profile = self._profile_name
        inst_id = self._instrument.inst_id
        runtime_credentials = getattr(self._runtime, "credentials", None)
        self._worker = _RefreshWorker(environment, self._instrument.inst_id, self._client)
        self._worker.ready.connect(lambda payload, serial=serial, profile=profile, environment=environment, inst_id=inst_id:
                                   self._render_if_current(payload, serial, profile, environment, inst_id, runtime_credentials))
        self._worker.failed.connect(lambda message, serial=serial: self._refresh_failed(serial, message))
        self._worker.finished.connect(lambda serial=serial: self._market_worker_finished(serial))
        self._worker.start()
        if refresh_private and self._private_worker is None:
            self._private_retry_after = now + self._private_retry_delay
            self._private_worker = _PrivateRefreshWorker(self._runtime, self._instrument)
            self._private_worker.ready.connect(lambda payload, profile=profile, environment=environment, inst_id=inst_id, credentials=runtime_credentials:
                                               self._private_render_if_current(payload, profile, environment, inst_id, credentials))
            self._private_worker.failed.connect(lambda message, profile=profile, environment=environment, inst_id=inst_id, credentials=runtime_credentials:
                                                 self._private_refresh_failed(profile, environment, inst_id, credentials, message))
            self._private_worker.finished.connect(self._private_worker_finished)
            self._private_worker.start()

    def _market_worker_finished(self, serial: int) -> None:
        self._worker = None
        queued = self._refresh_queued
        self._refresh_queued = False
        if queued and self._active:
            QTimer.singleShot(0, self.refresh)

    def _private_worker_finished(self) -> None:
        self._private_worker = None

    def _refresh_failed(self, serial: int, message: str) -> None:
        if serial == self._refresh_serial:
            self.book_status.setText(message)

    def _render_if_current(self, book, serial: int, profile: str, environment: str, inst_id: str, credentials) -> None:  # noqa: ANN001
        if (serial != self._refresh_serial or not self._active or self.isMinimized()
                or profile != self._profile_name or inst_id != getattr(self._instrument, "inst_id", "")):
            return
        runtime = load_runtime(profile) if profile else None
        if credentials is not None and (runtime is None or str(runtime.environment) != environment or runtime.credentials != credentials):
            return
        self._render_book(book)

    def _private_render_if_current(self, payload, profile: str, environment: str, inst_id: str, credentials) -> None:  # noqa: ANN001
        runtime = load_runtime(profile) if profile else None
        if (not self._active or profile != self._profile_name or self.isMinimized() or runtime is None or str(runtime.environment) != environment
                or runtime.credentials != credentials or inst_id != getattr(self._instrument, "inst_id", "")):
            return
        self._positions, self._orders = payload
        self._last_private_refresh = time.monotonic()
        self._private_retry_delay = 15.0
        self._private_retry_after = self._last_private_refresh + 15.0
        self._render_account_status()

    def _private_refresh_failed(self, profile: str, environment: str, inst_id: str, credentials, message: str) -> None:
        runtime = load_runtime(profile) if profile else None
        if (profile != self._profile_name or inst_id != getattr(self._instrument, "inst_id", "")
                or runtime is None or str(runtime.environment) != environment or runtime.credentials != credentials):
            return
        self._private_retry_delay = min(max(self._private_retry_delay * 2, 30.0), 300.0)
        self._private_retry_after = time.monotonic() + self._private_retry_delay
        self.account_status.setText(f"私有刷新失败，稍后重试：{message}")

    def _render_book(self, book) -> None:  # noqa: ANN001
        asks = sorted(book.asks, key=lambda row: row[0])[:5]
        bids = sorted(book.bids, key=lambda row: row[0], reverse=True)[:5]
        rows = [("卖", p, s) for p, s in reversed(asks)] + [("买", p, s) for p, s in bids]
        self.book.setRowCount(len(rows))
        for row, values in enumerate(rows):
            for col, value in enumerate(values):
                item = QTableWidgetItem(str(value)); item.setTextAlignment(Qt.AlignmentFlag.AlignCenter)
                item.setBackground(QBrush(QColor("#fff1f2" if row < 5 else "#ecfdf5")))
                self.book.setItem(row, col, item)
        if bids and asks:
            spread = asks[0][0] - bids[0][0]
            spread_pct = spread / bids[0][0] * Decimal(100) if bids[0][0] else None
            self.spread_status.setText(f"买一 {bids[0][0]} · 卖一 {asks[0][0]} · 价差 {spread} ({spread_pct:.4f}%)")
        self.book_status.setText(f"{self._instrument.inst_id} · 卖五至卖一 / 买一至买五 · 点击价格填价")
        self._render_account_status()

    def _render_account_status(self) -> None:
        inst_id = getattr(self._instrument, "inst_id", "")
        positions = [x for x in self._positions if getattr(x, "inst_id", "") == inst_id]
        orders = [x for x in self._orders if getattr(x, "inst_id", "") == inst_id]
        self.positions_table.setRowCount(len(positions))
        for row, position in enumerate(positions):
            side = str(position.pos_side or "").lower()
            direction = "多" if side == "long" or (side == "net" and position.position > 0) else "空" if side == "short" or (side == "net" and position.position < 0) else position.pos_side
            try:
                unit_amount, currency = _coin_per_contract(self._instrument, position.mark_price or position.last_price)
                coin_amount = abs(position.position) * unit_amount
                signed_amount = -coin_amount if direction == "空" else coin_amount
                quantity = f"{format_decimal(signed_amount)} {currency}（{format_decimal(abs(position.position))} 张）"
            except ValueError:
                coin_amount = None
                quantity = f"{format_decimal(position.position)} 张（币数待合约资料）"
            for col, value in enumerate((direction, quantity, position.avg_price, position.unrealized_pnl)):
                item = QTableWidgetItem(str(value if value is not None else "-"))
                if col == 1 and coin_amount is not None:
                    item.setData(Qt.ItemDataRole.UserRole, format_decimal(coin_amount))
                    item.setToolTip("双击带入币数到上方数量框")
                self.positions_table.setItem(row, col, item)
        self.orders_table.setRowCount(len(orders))
        for row, order in enumerate(orders):
            for col, value in enumerate((order.side, order.ord_type, order.price, f"{order.size} / {order.state}")):
                self.orders_table.setItem(row, col, QTableWidgetItem(str(value or "-")))
        self.account_status.setText(f"{inst_id or '未选择合约'} · 持仓 {len(positions)} 条 · 当前委托 {len(orders)} 条")

    def _book_clicked(self, row: int, col: int) -> None:
        if col == 1 and self.book.item(row, col):
            self.price.setText(self.book.item(row, col).text())

    def _position_quantity_double_clicked(self, row: int, col: int) -> None:
        if col != 1:
            return
        item = self.positions_table.item(row, col)
        amount = item.data(Qt.ItemDataRole.UserRole) if item is not None else None
        if amount:
            self.size.setText(str(amount))

    def _update_size_note(self, *_args) -> None:
        if self._instrument is None:
            self.size_note.setText("张数：—")
            return
        try:
            amount = Decimal(self.size.text().strip())
            price = Decimal(self.price.text().strip()) if self.price.text().strip() else None
            size, _ = _coin_to_order_size(self._instrument, amount, price)
            inverse = self._instrument.inst_type in {"FUTURES", "SWAP"} and str(self._instrument.ct_val_ccy or "").upper() in {"USD", "USDT", "USDC"}
            self.size_note.setText((f"折合 {format_decimal(size)} 张" + ("（按限价换算）" if inverse else ""))
                                   if self._instrument.inst_type != "SPOT" else "现货数量")
        except (InvalidOperation, ValueError):
            self.size_note.setText("张数：—")

    def _confirm_submit(self) -> None:
        if self._submit_pending:
            return
        if self._runtime is None or self._instrument is None or self.inst.text().strip().upper()!=self._instrument.inst_id:
            QMessageBox.warning(self, "无法下单", "请先加载账户和合约。"); return
        try:
            coin_size = Decimal(self.size.text().strip()); price = Decimal(self.price.text().strip())
            if not coin_size.is_finite() or coin_size <= 0 or not price.is_finite() or price <= 0:
                raise ValueError("数量和价格必须是正数。")
            size, currency = _coin_to_order_size(self._instrument, coin_size, price)
            side = str(self.side.currentData())
            if self._instrument.tick_size and price % self._instrument.tick_size != 0:
                raise ValueError(f"价格必须符合 tick 大小 {self._instrument.tick_size}。")
            runtime = self._runtime
            profile = self._profile_name
            environment = str(runtime.environment)
            instrument = self._instrument
            if self._submit_pending:
                return
            self._submit_pending = True
            self._submit_button.setEnabled(False)
            derivative_mode = "双向持仓：positionSide 按买卖方向设置" if runtime.position_mode == "long_short" else "净持仓：若该方向会减少现有仓位，系统将在提交前拒绝"
            message = (f"账户：{profile}\n环境：{environment}\n合约：{instrument.inst_id}\n"
                       f"买卖：{side}\n数量：{format_decimal(coin_size)} {currency}\n"
                       f"实际委托：{format_decimal(size)} {'张' if instrument.inst_type != 'SPOT' else currency}\n"
                       f"限价：{price}\n{derivative_mode}\n\n仅提交普通限价开仓单，不修改止盈止损。")
            if QMessageBox.question(self, "确认提交限价单", message, QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No, QMessageBox.StandardButton.No) != QMessageBox.StandardButton.Yes:
                self._submit_pending = False
                self._submit_button.setEnabled(True)
                return
            if (profile != self._profile_name or environment != str(getattr(self._runtime, "environment", ""))
                    or instrument.inst_id != getattr(self._instrument, "inst_id", "")):
                raise ValueError("账户或合约已变化，已取消提交。请重新确认订单。")
            latest_runtime = load_runtime(profile) if profile else None
            if latest_runtime is None or latest_runtime.credentials != runtime.credentials or str(latest_runtime.environment) != environment:
                raise ValueError("账户凭据或环境已变化，已取消提交。请重新确认订单。")
            current_side, current_size, current_price = str(self.side.currentData()), Decimal(self.size.text().strip()), Decimal(self.price.text().strip())
            if current_side != side or current_size != coin_size or current_price != price:
                raise ValueError("订单参数已变化，已取消提交。请重新确认订单。")
            self._submit = _SubmitWorker(runtime, instrument, side, size, price)
            self._submit.done.connect(self._submit_result)
            self._submit.start()
        except (InvalidOperation, ValueError) as exc:
            self._submit_pending = False
            self._submit_button.setEnabled(True)
            QMessageBox.warning(self, "委托参数无效", str(exc))

    def _submit_result(self, status: str, message: str) -> None:
        self._submit_pending = False
        self._submit_button.setEnabled(True)
        if status == "ok":
            self._last_private_refresh = 0.0
            self._private_retry_after = 0.0
            QMessageBox.information(self, "委托已提交", f"交易所订单编号：{message}")
            self.refresh()
        elif status == "unknown":
            QMessageBox.warning(self, "委托结果待核实", message)
        else:
            QMessageBox.warning(self, "委托失败", message)

    def showEvent(self, event) -> None:  # noqa: ANN001
        super().showEvent(event)
        if self._active:
            QTimer.singleShot(0, self.refresh)

    def changeEvent(self, event) -> None:  # noqa: ANN001
        super().changeEvent(event)
        app = QApplication.instance()
        if self._active and not self.isMinimized() and (app is None or app.applicationState() == Qt.ApplicationState.ApplicationActive):
            self._timer.start()
            QTimer.singleShot(0, self.refresh)
        elif self.isMinimized():
            self._timer.stop()

    def hideEvent(self, event) -> None:  # noqa: ANN001
        super().hideEvent(event)
        self._timer.stop()

    def begin_shutdown(self, finished) -> None:
        self.set_page_active(False)
        self._queued_instrument = None
        def wait_for_workers():
            workers=(self._worker,self._private_worker,self._instrument_worker,getattr(self,"_submit",None))
            if any(worker is not None and worker.isRunning() for worker in workers):
                QTimer.singleShot(75, wait_for_workers)
            else:
                finished()
        wait_for_workers()

    def closeEvent(self, event) -> None:  # noqa: ANN001
        self._timer.stop()
        self._refresh_serial += 1
        workers = [self._worker, self._private_worker, self._instrument_worker, getattr(self, "_submit", None)]
        for worker in workers:
            if worker is not None and worker.isRunning():
                worker.wait(5000)
        super().closeEvent(event)
