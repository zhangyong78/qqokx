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
    QAbstractItemView, QInputDialog, QMessageBox, QPushButton, QSplitter, QTableWidget, QTableWidgetItem,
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


DERIVATIVES = {"SWAP", "FUTURES"}


def _position_side(position) -> str:
    return position.pos_side if position.pos_side in {"long", "short"} else ("short" if position.position < 0 else "long")


def _available_position(position) -> Decimal:
    available = getattr(position, "avail_position", None)
    return min(abs(position.position), abs(available)) if available is not None else abs(position.position)


def _has_protection(raw: dict) -> bool:
    return any(raw.get(key) for key in ("attachAlgoOrds", "tpTriggerPx", "slTriggerPx"))


def _validate_price(client, instrument, price: Decimal) -> None:
    tick = instrument.tick_size
    if instrument.inst_type == "OPTION":
        family = "-".join(instrument.inst_id.split("-")[:2])
        bands = client.get_option_tick_bands(family)
        band = next((b for b in bands if b.min_price <= price and (b.max_price is None or price < b.max_price)), None)
        if band is None:
            raise ValueError("价格超出该期权报价档位。")
        tick = band.tick_size
    if not tick or price % tick:
        raise ValueError(f"价格不符合交易所报价步长 {tick or '—'}。")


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
                inst_types=(kind,), limit=100, include_algo=False, inst_id=self.instrument.inst_id,
            )
            assets = ()
            if kind == "SPOT":
                overview = client.get_account_overview(self.runtime.credentials, environment=self.runtime.environment, prefer_cache=False)
                assets = overview.details
            self.ready.emit((positions, orders, assets))
        except Exception as exc:  # noqa: BLE001
            self.failed.emit(str(exc))


class _SubmitWorker(QThread):
    done = Signal(str, str)

    def __init__(self, runtime, instrument, side: str, size: Decimal, price: Decimal | None, ord_type: str = "limit", reduce_only: bool = False, trade_mode: str | None = None) -> None:  # noqa: ANN001
        super().__init__()
        self.runtime, self.instrument = runtime, instrument
        self.side, self.size, self.price, self.ord_type, self.reduce_only = side, size, price, ord_type, reduce_only
        self.trade_mode = trade_mode

    def run(self) -> None:
        try:
            client = OkxRestClient()
            manager = _shared_manager()
            kind = self.instrument.inst_type
            if kind not in {"SPOT", "SWAP", "FUTURES", "OPTION"}:
                raise ValueError("该产品不支持盘口委托。")
            runtime = self.runtime
            if self.trade_mode is not None:
                runtime = replace(runtime, trade_mode=self.trade_mode)
            if self.ord_type not in {"limit", "market"} or (self.ord_type == "limit") != (self.price is not None):
                raise ValueError("委托类型或委托价无效。")
            if kind != "SPOT":
                account = client.get_account_config(runtime.credentials, environment=runtime.environment)
                mode = {"net_mode": "net", "long_short_mode": "long_short"}.get(account.position_mode)
                if mode is None:
                    raise ValueError("未能确认交易所持仓模式。")
                runtime = replace(runtime, position_mode=mode)
            if kind == "OPTION" and (self.ord_type != "limit" or self.reduce_only):
                raise ValueError("期权仅支持普通限价买卖。")
            if self.price is not None:
                _validate_price(client, self.instrument, self.price)
            position_side = "long" if self.side == "buy" else "short"
            if self.reduce_only:
                if kind not in DERIVATIVES:
                    raise ValueError("仅支持永续和交割合约减仓委托。")
                positions = client.get_positions(runtime.credentials, environment=runtime.environment, inst_type=kind, prefer_cache=False)
                position_side = "long" if self.side == "sell" else "short"
                exchange_side = "net" if runtime.position_mode == "net" else position_side
                matching = [p for p in positions if p.inst_id == self.instrument.inst_id and p.pos_side == exchange_side
                            and p.mgn_mode == runtime.trade_mode and _position_side(p) == position_side
                            and _available_position(p) >= self.size]
                if len(matching) != 1:
                    raise ValueError("无法核对方向、保证金模式或最新可平数量，请刷新持仓。")
            elif kind in DERIVATIVES and runtime.position_mode == "net":
                positions = client.get_positions(runtime.credentials, environment=runtime.environment, inst_type=kind, prefer_cache=False)
                if any(p.inst_id == self.instrument.inst_id and p.mgn_mode == runtime.trade_mode and p.position
                       and _position_side(p) != position_side for p in positions):
                    raise ValueError("净仓下此方向会减少现有仓位，请选择平仓。")
            if not self.reduce_only:
                manager.validate_opening_capacity(instrument=self.instrument, runtime=runtime, side=self.side, size=self.size)
            config = manager._build_config(self.instrument.inst_id, runtime)
            client_id = "DB" + uuid4().hex[:30]
            try:
                result = client.place_simple_order(
                    runtime.credentials, config, inst_id=self.instrument.inst_id,
                    side=self.side, size=self.size, ord_type=self.ord_type, cl_ord_id=client_id,
                    pos_side=position_side if kind in DERIVATIVES and runtime.position_mode == "long_short" else None,
                    price=self.price, instrument=self.instrument, reduce_only=self.reduce_only and runtime.position_mode == "net",
                    book_ticket=True,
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


class _OrderActionWorker(QThread):
    done = Signal(str, str)

    def __init__(self, runtime, instrument, order, price: Decimal | None) -> None:
        super().__init__()
        self.runtime, self.instrument, self.order, self.price = runtime, instrument, order, price

    def run(self) -> None:
        submitted = False
        try:
            client = OkxRestClient()
            runtime, instrument, order = self.runtime, self.instrument, self.order
            key = {"inst_id": instrument.inst_id, "ord_id": order.order_id}
            config = _shared_manager()._build_config(instrument.inst_id, runtime)
            if self.price is not None:
                _validate_price(client, instrument, self.price)
            live = client.get_order(runtime.credentials, config, **key)
            if (live.ord_id != order.order_id or live.raw.get("instId") != instrument.inst_id
                    or live.state not in {"live", "partially_filled"} or live.ord_type != "limit"
                    or (live.state, live.side, live.price, live.size, live.filled_size) !=
                    (order.state, order.side, order.price, order.size, order.filled_size)):
                raise ValueError("委托状态已变化，请刷新后重新确认。")
            if self.price is not None:
                if _has_protection(live.raw) or (instrument.inst_type == "OPTION" and live.raw.get("pxType") in {"pxUsd", "pxVol"}):
                    raise ValueError("请在原委托入口修改带保护或以美元、波动率报价的订单。")
            submitted = True
            if self.price is None:
                client.cancel_order_by_id(runtime.credentials, environment=runtime.environment, **key)
            else:
                client.amend_order(runtime.credentials, environment=runtime.environment, new_price=self.price, **key)
            after = client.get_order(runtime.credentials, config, **key)
            confirmed = after.state in {"canceled", "mmp_canceled"} if self.price is None else after.price == self.price
            if confirmed:
                self.done.emit("managed", f"交易所已确认操作 · {order.order_id}")
            else:
                self.done.emit("unknown", f"交易所已受理，请刷新核对委托 {order.order_id}。")
        except Exception as exc:  # noqa: BLE001
            self.done.emit("unknown" if submitted else "error", str(exc))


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
    """Order book, manual order entry, positions, and open orders."""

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
        self._spot_assets = ()
        self._displayed_positions = []
        self._displayed_orders = []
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
        self.order_type = QComboBox(); self.order_type.addItem("限价", "limit"); self.order_type.addItem("市价", "market")
        self.intent = QComboBox(); self.intent.addItem("开仓", "open"); self.intent.addItem("平仓", "close")
        self.margin = QComboBox(); self.margin.addItem("全仓", "cross"); self.margin.addItem("逐仓", "isolated")
        self.size_unit = QComboBox(); self.size_unit.addItem("币", "coin"); self.size_unit.addItem("张", "contracts")
        form.addRow("订单类型", self.order_type)
        form.addRow("方向", self.side)
        form.addRow("持仓动作", self.intent)
        form.addRow("保证金", self.margin)
        self.size_label = QLabel("数量（币）")
        self.size_note = QLabel("张数：—")
        size_layout = QVBoxLayout()
        size_input = QHBoxLayout()
        size_input.addWidget(self.size, 1)
        size_input.addWidget(self.size_unit)
        size_layout.addLayout(size_input)
        size_layout.addWidget(self.size_note)
        self.price_label = QLabel("限价")
        form.addRow(self.size_label, size_layout); form.addRow(self.price_label, self.price)
        self.size.textChanged.connect(self._update_size_note)
        self.price.textChanged.connect(self._update_size_note)
        self.order_type.currentIndexChanged.connect(self._sync_ticket)
        self.size_unit.currentIndexChanged.connect(self._update_size_note)
        self._submit_button = QPushButton("预览委托")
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
            table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
            table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
            table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
            table.itemSelectionChanged.connect(self._sync_actions)
        self._close_button = QPushButton("带入平仓")
        self._close_button.clicked.connect(self._fill_selected_position)
        self._amend_button = QPushButton("改单")
        self._amend_button.clicked.connect(lambda: self._manage_order(amend=True))
        self._cancel_button = QPushButton("撤单")
        self._cancel_button.clicked.connect(lambda: self._manage_order(amend=False))
        self._refresh_account_button = QPushButton("刷新")
        self._refresh_account_button.clicked.connect(self._force_account_refresh)
        self.account_tabs = QTabWidget()
        self.account_tabs.addTab(self.positions_table, "持仓")
        self.account_tabs.addTab(self.orders_table, "当前委托")
        self.account_tabs.currentChanged.connect(self._sync_actions)
        split.addWidget(ticket); split.setSizes([600, 420])
        footer = QHBoxLayout()
        footer.addWidget(self.account_status, 1)
        for button in (self._close_button, self._amend_button, self._cancel_button, self._refresh_account_button):
            footer.addWidget(button)
        root.addLayout(footer)
        root.addWidget(self.account_tabs, 1)
        self._sync_actions()
        self._sync_ticket()
        self._timer = QTimer(self); self._timer.setInterval(2000); self._timer.timeout.connect(self.refresh)
        app = QApplication.instance()
        if app is not None:
            app.applicationStateChanged.connect(self._on_application_state_changed)

    def apply_workspace_profile(self, profile_name: str) -> None:
        new_profile = str(profile_name or "").strip()
        if new_profile != self._profile_name:
            self._positions, self._orders = [], []
            self._spot_assets = ()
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
        self.margin.setCurrentIndex(1 if getattr(self._runtime, "trade_mode", None) == "isolated" else 0)
        self.intent.setCurrentIndex(0)
        self._private_retry_after = 0.0
        self._positions, self._orders = [], []
        self._spot_assets = ()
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
            self.intent.setCurrentIndex(0)
            self.order_type.setCurrentIndex(0)
            self.size_unit.setCurrentIndex(0)
            self.size.clear()
            self.price.clear()
            self.size_label.setText("数量（币）")
            self.size_note.setText("张数：—")
            self._private_retry_after = 0.0
            self.book.setRowCount(0)
            self.spread_status.setText("买卖价差：等待数据")
            self._positions, self._orders = [], []
            self._spot_assets = ()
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
            self.account_tabs.setCurrentIndex(0)
            self.positions_table.selectRow(0)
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
        self._sync_ticket()
        self._update_size_note()
        position = self._pending_position
        self._pending_position = None
        if position is not None and getattr(position, "inst_id", "") == instrument.inst_id:
            self._positions = [position]
            self._render_account_status()
            self.account_tabs.setCurrentIndex(0)
            self.positions_table.selectRow(0)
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
        self._positions, self._orders, self._spot_assets = payload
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

    def _render_account_status(self) -> None:
        inst_id = getattr(self._instrument, "inst_id", "")
        selected_position = self._selected(self.positions_table, self._displayed_positions)
        selected_order = self._selected(self.orders_table, self._displayed_orders)
        positions = [x for x in self._positions if getattr(x, "inst_id", "") == inst_id]
        orders = [x for x in self._orders if getattr(x, "inst_id", "") == inst_id]
        self._displayed_positions, self._displayed_orders = positions, orders
        self.positions_table.clearSelection()
        self.orders_table.clearSelection()
        self.positions_table.setRowCount(len(positions))
        spot = getattr(self._instrument, "inst_type", "") == "SPOT"
        self.positions_table.setHorizontalHeaderLabels(
            ["币种", "可用余额", "余额", "权益"] if spot else ["持仓方向", "数量", "均价", "未实现盈亏"])
        if spot:
            balances = {asset.ccy: asset for asset in self._spot_assets}
            currencies = inst_id.split("-")
            self.positions_table.setRowCount(len(currencies))
            for row, currency in enumerate(currencies):
                asset = balances.get(currency)
                for col, value in enumerate((currency, getattr(asset, "available_balance", None),
                                             getattr(asset, "cash_balance", None), getattr(asset, "equity", None))):
                    self.positions_table.setItem(row, col, QTableWidgetItem(str(value if value is not None else "—")))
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
            if (selected_position and selected_position.inst_id == position.inst_id
                    and selected_position.pos_side == position.pos_side and _position_side(selected_position) == _position_side(position)
                    and getattr(selected_position, "mgn_mode", None) == getattr(position, "mgn_mode", None)):
                self.positions_table.selectRow(row)
        self.orders_table.setRowCount(len(orders))
        for row, order in enumerate(orders):
            for col, value in enumerate((order.side, order.ord_type, order.price, f"{order.size} / {order.state}")):
                self.orders_table.setItem(row, col, QTableWidgetItem(str(value or "-")))
            if selected_order and getattr(selected_order, "order_id", None) == getattr(order, "order_id", None):
                self.orders_table.selectRow(row)
        self.account_status.setText(f"{inst_id or '未选择合约'} · 持仓 {len(positions)} 条 · 当前委托 {len(orders)} 条")
        self.account_tabs.setTabText(0, "现货资产" if spot else f"持仓 ({len(positions)})")
        self.account_tabs.setTabText(1, f"当前委托 ({len(orders)})")
        self._sync_actions()

    def _book_clicked(self, row: int, col: int) -> None:
        if col == 1 and self.book.item(row, col):
            self.order_type.setCurrentIndex(0)
            self.price.setText(self.book.item(row, col).text())

    @staticmethod
    def _selected(table, rows):
        selection = table.selectionModel().selectedRows()
        index = selection[0].row() if selection else -1
        return rows[index] if 0 <= index < len(rows) else None

    def _sync_actions(self, *_args) -> None:
        position_tab = self.account_tabs.currentIndex() == 0
        kind = getattr(self._instrument, "inst_type", "")
        row = self._selected(self.positions_table, self._displayed_positions)
        order = self._selected(self.orders_table, self._displayed_orders)
        self._close_button.setVisible(position_tab and kind in DERIVATIVES | {"OPTION"})
        self._close_button.setText("反向限价" if kind == "OPTION" else "带入平仓")
        self._close_button.setEnabled(row is not None and _available_position(row) > 0 and not self._submit_pending)
        self._amend_button.setVisible(not position_tab)
        self._cancel_button.setVisible(not position_tab)
        active = order is not None and getattr(order, "order_id", None) and order.state in {"live", "partially_filled"} and order.ord_type == "limit"
        self._cancel_button.setEnabled(bool(active and not self._submit_pending))
        raw = getattr(order, "raw", {})
        self._amend_button.setEnabled(bool(active and not self._submit_pending and not _has_protection(raw)
                                           and raw.get("pxType") not in {"pxUsd", "pxVol"}))

    def _sync_ticket(self, *_args) -> None:
        kind = getattr(self._instrument, "inst_type", "")
        can_market = kind in DERIVATIVES | {"SPOT"}
        self.order_type.model().item(1).setEnabled(can_market)
        if not can_market and self.order_type.currentData() == "market":
            self.order_type.setCurrentIndex(0)
        market = self.order_type.currentData() == "market"
        self.price.setVisible(not market)
        self.price_label.setVisible(not market)
        self.intent.setEnabled(kind in DERIVATIVES)
        self.margin.setEnabled(kind in DERIVATIVES)
        self.size_unit.setEnabled(bool(kind and kind != "SPOT"))
        if kind == "SPOT":
            self.size_unit.setCurrentIndex(0)
        self._submit_button.setEnabled(not self._submit_pending and self._instrument is not None)
        self._update_size_note()
        self._sync_actions()

    def _fill_selected_position(self) -> None:
        position = self._selected(self.positions_table, self._displayed_positions)
        if position is None or self._instrument is None or not _available_position(position):
            return
        kind = self._instrument.inst_type
        if kind in DERIVATIVES:
            mode = getattr(position, "mgn_mode", None)
            if mode not in {"cross", "isolated"}:
                self.account_status.setText("无法确认该持仓的保证金模式。")
                return
            self.margin.setCurrentIndex(self.margin.findData(mode))
            self.intent.setCurrentIndex(1)
        elif kind == "OPTION":
            self.intent.setCurrentIndex(0)
        else:
            return
        self.order_type.setCurrentIndex(0)
        self.side.setCurrentIndex(0 if _position_side(position) == "short" else 1)
        self.size_unit.setCurrentIndex(1)
        self.size.setText(format_decimal(_available_position(position)))
        self.account_status.setText("期权反向委托可能改变持仓方向，请核对条款。" if kind == "OPTION" else "已带入平仓参数，请核对数量和价格。")
        self.price.setFocus()

    def _force_account_refresh(self) -> None:
        self._private_retry_after = 0.0
        self.refresh()

    def _manage_order(self, *, amend: bool) -> None:
        order = self._selected(self.orders_table, self._displayed_orders)
        if order is None or not (self._amend_button if amend else self._cancel_button).isEnabled():
            return
        runtime, instrument, profile = self._runtime, self._instrument, self._profile_name
        if runtime is None or instrument is None:
            return
        new_price = None
        if amend:
            value, accepted = QInputDialog.getText(self, "改单", "新委托价", text=str(order.price))
            if not accepted:
                return
            try:
                new_price = Decimal(value.strip())
                if not new_price.is_finite() or new_price <= 0:
                    raise ValueError
            except (InvalidOperation, ValueError):
                QMessageBox.warning(self, "价格无效", "请输入大于 0 的价格。")
                return
        action = f"改价至 {new_price}" if amend else "撤销剩余委托"
        message = (f"{profile} · {runtime.environment}\n{instrument.inst_id} · {order.order_id}\n"
                   f"{order.side} · 原价 {order.price} · 总量 {order.size} · 已成交 {order.filled_size or 0}\n{action}")
        if QMessageBox.question(self, "确认委托操作", message, defaultButton=QMessageBox.StandardButton.No) != QMessageBox.StandardButton.Yes:
            return
        latest = load_runtime(profile) if profile else None
        if self._submit_pending or self._profile_name != profile or self._instrument is not instrument or self.inst.text().strip().upper() != instrument.inst_id or latest != runtime:
            QMessageBox.warning(self, "操作已取消", "账户或合约已变化，请重新选择。")
            return
        self._start_submit(_OrderActionWorker(runtime, instrument, order, new_price))

    def _position_quantity_double_clicked(self, row: int, col: int) -> None:
        if col != 1:
            return
        item = self.positions_table.item(row, col)
        amount = item.data(Qt.ItemDataRole.UserRole) if item is not None else None
        if amount:
            self.size_unit.setCurrentIndex(0)
            self.size.setText(str(amount))

    def _ticket_size(self, amount: Decimal, price: Decimal | None) -> tuple[Decimal, str]:
        if not amount.is_finite() or amount <= 0:
            raise ValueError("数量必须大于 0。")
        if self.size_unit.currentData() == "contracts" and self._instrument.inst_type != "SPOT":
            lot, minimum = self._instrument.lot_size, self._instrument.min_size
            if not lot or not minimum or amount < minimum or amount % lot:
                raise ValueError(f"张数至少为 {minimum}，步长为 {lot}。")
            return amount, "张"
        return _coin_to_order_size(self._instrument, amount, price)

    def _update_size_note(self, *_args) -> None:
        if self._instrument is None:
            self.size_note.setText("张数：—")
            return
        try:
            amount = Decimal(self.size.text().strip())
            market = self.order_type.currentData() == "market"
            price = Decimal(self.price.text().strip()) if not market and self.price.text().strip() else None
            size, unit = self._ticket_size(amount, price)
            inverse = self._instrument.inst_type in {"FUTURES", "SWAP"} and str(self._instrument.ct_val_ccy or "").upper() in {"USD", "USDT", "USDC"}
            self.size_note.setText((f"实际委托 {format_decimal(size)} 张" + ("（按限价换算）" if inverse and unit != "张" else ""))
                                   if self._instrument.inst_type != "SPOT" else "现货数量")
        except (InvalidOperation, ValueError):
            inverse_market = self.order_type.currentData() == "market" and self._instrument.inst_type in DERIVATIVES and self._instrument.ct_val_ccy in {"USD", "USDT", "USDC"}
            self.size_note.setText("反向合约市价单请按张数填写。" if inverse_market else "张数：—")

    def _ticket_terms(self):
        instrument = self._instrument
        order_type = self.order_type.currentData()
        price = Decimal(self.price.text().strip()) if order_type == "limit" else None
        if price is not None and (not price.is_finite() or price <= 0):
            raise ValueError("委托价必须大于 0。")
        if order_type == "market" and instrument.inst_type == "OPTION":
            raise ValueError("期权支持限价买卖。")
        amount = Decimal(self.size.text().strip())
        size, unit = self._ticket_size(amount, price)
        close = instrument.inst_type in DERIVATIVES and self.intent.currentData() == "close"
        margin = self.margin.currentData() if instrument.inst_type in DERIVATIVES else "cross" if instrument.inst_type == "OPTION" else None
        return self.side.currentData(), amount, size, unit, price, order_type, close, margin

    def _confirm_submit(self) -> None:
        if self._submit_pending:
            return
        if self._runtime is None or self._instrument is None or self.inst.text().strip().upper()!=self._instrument.inst_id:
            QMessageBox.warning(self, "无法下单", "请先加载账户和合约。"); return
        try:
            terms = self._ticket_terms()
            side, amount, size, unit, price, order_type, close, margin = terms
            runtime = self._runtime
            profile = self._profile_name
            environment = str(runtime.environment)
            instrument = self._instrument
            if self._submit_pending:
                return
            self._submit_pending = True
            self._submit_button.setEnabled(False)
            kind = instrument.inst_type
            action = ("平仓" if close else "开仓") if kind in DERIVATIVES else "买卖"
            price_label = f"限价 {price}" if price is not None else "市价，成交价可能变动"
            option_note = "\n期权买卖成交后可能改变持仓方向。" if kind == "OPTION" else ""
            message = (f"账户：{profile}\n环境：{environment}\n合约：{instrument.inst_id}\n"
                       f"{'买入' if side == 'buy' else '卖出'} · {action} · {price_label}\n数量：{format_decimal(amount)} {unit}\n"
                       f"实际委托：{format_decimal(size)} {'张' if kind != 'SPOT' else unit}{option_note}")
            if margin:
                message += "\n保证金：" + ("全仓" if margin == "cross" else "逐仓")
            if QMessageBox.question(self, "确认提交委托", message, QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No, QMessageBox.StandardButton.No) != QMessageBox.StandardButton.Yes:
                self._submit_pending = False
                self._sync_ticket()
                return
            if (profile != self._profile_name or environment != str(getattr(self._runtime, "environment", ""))
                    or instrument.inst_id != getattr(self._instrument, "inst_id", "")):
                raise ValueError("账户或合约已变化，已取消提交。请重新确认订单。")
            latest_runtime = load_runtime(profile) if profile else None
            if latest_runtime is None or latest_runtime.credentials != runtime.credentials or str(latest_runtime.environment) != environment:
                raise ValueError("账户凭据或环境已变化，已取消提交。请重新确认订单。")
            if terms != self._ticket_terms():
                raise ValueError("订单参数已变化，已取消提交。请重新确认订单。")
            if margin and margin != getattr(runtime,"trade_mode",margin):
                runtime = replace(runtime, trade_mode=margin)
            worker = (_SubmitWorker(runtime, instrument, side, size, price) if order_type == "limit" and not close
                      else _SubmitWorker(runtime, instrument, side, size, price, order_type, close))
            self._start_submit(worker)
        except (InvalidOperation, ValueError) as exc:
            self._submit_pending = False
            self._sync_ticket()
            QMessageBox.warning(self, "委托参数无效", str(exc))

    def _start_submit(self, worker) -> None:
        self._submit_pending = True
        self._sync_ticket()
        self._submit = worker
        worker.done.connect(self._submit_result)
        worker.start()

    def _submit_result(self, status: str, message: str) -> None:
        self._submit_pending = False
        self._sync_ticket()
        if status in {"ok", "managed"}:
            self._force_account_refresh()
            QMessageBox.information(self, "委托回报", f"交易所订单编号：{message}" if status == "ok" else message)
        elif status == "unknown":
            self._force_account_refresh()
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
        if self._active and self.isVisible() and not self.isMinimized() and (app is None or app.applicationState() == Qt.ApplicationState.ApplicationActive):
            self._timer.start()
            QTimer.singleShot(0, self.refresh)
        else:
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
