"""Safety primitives for closing an existing two-leg OPTION position.

This module intentionally does not use the arbitrage executor: that executor may
change execution mode and complete a partially filled leg with a taker order.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import threading
import time

from PySide6.QtCore import QThread, Signal
from PySide6.QtWidgets import (
    QComboBox, QDialog, QDialogButtonBox, QFormLayout, QGroupBox, QHBoxLayout, QLabel,
    QLineEdit, QMessageBox, QPushButton, QTextEdit, QVBoxLayout,
)

from okx_quant.app_paths import state_dir_path
from okx_quant.arbitrage.arbitrage_executor import _build_strategy_config
from okx_quant.arbitrage.models import ArbitrageTradeRuntime
from okx_quant.client_order_id import new_custom_order_id
from okx_quant.models import Instrument
from okx_quant.okx_client import OkxApiError, OkxOrderBook, OkxOrderStatus, OkxPosition, OkxRestClient, OkxTicker
from okx_quant.option_strategy import parse_option_contract
from okx_quant.pricing import format_decimal, snap_to_increment
from roll_terminal_qt.app_icon import apply_qt_window_icon
from roll_terminal_qt.runtime import load_runtime


@dataclass(frozen=True)
class CloseLeg:
    inst_id: str
    position_side: str
    position_qty: Decimal
    available_qty: Decimal
    best_bid: Decimal
    best_ask: Decimal
    mark_price: Decimal
    max_mark_deviation_pct: Decimal


@dataclass(frozen=True)
class CloseOrderPlan:
    inst_id: str
    side: str
    qty: Decimal
    price: Decimal


class _QuoteNotReady(Exception):
    """Wait for an acceptable quote without cancelling the existing orders."""


def _validate_option_order_quantity(qty: Decimal, spec: dict | None, inst_id: str) -> None:
    try:
        if not isinstance(spec, dict) or str(spec.get("state", "")).lower() != "live":
            raise ValueError("合约规格未取得或合约不可交易")
        minimum = Decimal(str(spec["minSz"]))
        step = Decimal(str(spec["lotSz"]))
        maximum = Decimal(str(spec["maxLmtSz"]))
        if any(not value.is_finite() or value <= 0 for value in (qty, minimum, step, maximum)):
            raise ValueError("数量或合约规格无效")
        if qty < minimum or qty > maximum or qty % step != 0:
            raise ValueError(f"数量须不少于 {minimum} 张、不超过 {maximum} 张，且是 {step} 张的整数倍")
    except (KeyError, ArithmeticError, ValueError) as exc:
        raise ValueError(f"{inst_id}：{exc}") from exc


def build_close_order(leg: CloseLeg, *, qty: Decimal) -> CloseOrderPlan:
    """Build a passive close order and reject unsafe or malformed snapshots."""
    side_pos = leg.position_side.strip().lower()
    if side_pos not in {"long", "short"}:
        raise ValueError("期权持仓方向必须明确为 long 或 short")
    if not leg.inst_id or not qty.is_finite() or qty <= 0:
        raise ValueError("合约编号及平仓张数无效；张数必须大于 0")
    if leg.available_qty < qty or leg.position_qty < qty:
        raise ValueError(f"{leg.inst_id} 当前可平持仓不足 {qty} 张")
    if leg.best_bid <= 0 or leg.best_ask <= 0 or leg.best_bid > leg.best_ask:
        raise ValueError(f"{leg.inst_id} 盘口无效或买卖价交叉")
    if leg.mark_price <= 0:
        raise ValueError(f"{leg.inst_id} 标记价无效")
    if leg.max_mark_deviation_pct <= 0:
        raise ValueError("标记价偏离阈值必须大于 0")

    side = "sell" if side_pos == "long" else "buy"
    price = leg.best_ask if side == "sell" else leg.best_bid
    if (side == "sell" and price <= leg.mark_price) or (side == "buy" and price >= leg.mark_price):
        raise ValueError(f"{leg.inst_id} 最新盘口不满足卖价>标记价/买价<标记价，暂停提交")
    deviation_pct = abs(price - leg.mark_price) / leg.mark_price * Decimal("100")
    if deviation_pct > leg.max_mark_deviation_pct:
        raise ValueError(
            f"{leg.inst_id} 盘口价偏离标记价 {deviation_pct}% ，超过阈值 "
            f"{leg.max_mark_deviation_pct}%"
        )
    return CloseOrderPlan(inst_id=leg.inst_id, side=side, qty=qty, price=price)


def paired_fill_qty(left_filled: Decimal, right_filled: Decimal) -> Decimal:
    """Quantity safe to count as completed only when both legs match."""
    if left_filled < 0 or right_filled < 0:
        raise ValueError("成交数量不能为负数")
    if left_filled != right_filled:
        raise ValueError("双腿成交量不相等，必须暂停后续批次并保留订单状态")
    return left_filled


def remaining_capacity(position_qty: Decimal, open_order_remaining: Decimal) -> Decimal:
    """Cap new close orders against current position less active close orders."""
    if position_qty < 0 or open_order_remaining < 0:
        raise ValueError("持仓量和在途委托剩余量不能为负")
    return max(Decimal("0"), position_qty - open_order_remaining)


def can_add_close_pair(
    *,
    left_open_remaining: Decimal,
    right_open_remaining: Decimal,
    per_leg_limit: Decimal,
    batch_qty: Decimal,
    unpaired_filled: Decimal = Decimal("0"),
) -> bool:
    """Whether another matched batch fits each leg's outstanding-order cap."""
    values = (left_open_remaining, right_open_remaining, per_leg_limit, batch_qty, unpaired_filled)
    if any(value < 0 for value in values) or per_leg_limit <= 0 or batch_qty <= 0:
        raise ValueError("在途数量、上限和批次数量无效")
    if unpaired_filled > 0:
        return False
    return (
        left_open_remaining + batch_qty <= per_leg_limit
        and right_open_remaining + batch_qty <= per_leg_limit
    )


def require_confirmed_account(expected_account: str, current_account: str) -> None:
    """Stop if an account switch occurred after a plan/journal was created."""
    if not expected_account or expected_account != current_account:
        raise RuntimeError("账户与任务启动时不一致，禁止继续提交；需先核对原账户订单和持仓")


def _position_direction(position: OkxPosition) -> str:
    raw = str(position.pos_side or "").lower()
    return raw if raw in {"long", "short"} else ("long" if position.position > 0 else "short")


def _journal_path(runtime: ArbitrageTradeRuntime) -> Path:
    profile = runtime.credential_profile_name or runtime.credentials.profile_name or runtime.credentials.api_key
    identity = hashlib.sha256(f"{runtime.environment}|{profile}".encode()).hexdigest()[:20]
    return state_dir_path() / f"option_pair_close_{identity}.json"


@dataclass(frozen=True)
class _Refresh:
    positions: tuple[OkxPosition, ...]
    instruments: dict[str, Instrument]
    tickers: dict[str, OkxTicker]
    order_specs: dict[str, dict[str, str]]


class _RefreshThread(QThread):
    done = Signal(object)
    failed = Signal(str)

    def __init__(self, runtime: ArbitrageTradeRuntime, client: OkxRestClient, parent=None):
        super().__init__(parent)
        self.runtime, self.client = runtime, client

    def run(self) -> None:
        try:
            positions = tuple(p for p in self.client.get_positions(
                self.runtime.credentials, environment=self.runtime.environment,
                inst_type="OPTION", prefer_cache=False) if abs(p.position) > 0)
            families = {parse_option_contract(p.inst_id).inst_family for p in positions}
            instruments: dict[str, Instrument] = {}
            tickers: dict[str, OkxTicker] = {}
            order_specs: dict[str, dict[str, str]] = {}
            for family in families:
                instruments.update({i.inst_id: i for i in self.client.get_option_instruments(inst_family=family)
                                    if str(i.state).lower() == "live"})
                tickers.update({t.inst_id: t for t in self.client.get_tickers("OPTION", inst_family=family)})
                payload = self.client._request("GET", "/api/v5/public/instruments",
                                               params={"instType": "OPTION", "instFamily": family})
                order_specs.update({item["instId"]: item for item in payload.get("data", []) if item.get("instId")})
            self.done.emit(_Refresh(positions, instruments, tickers, order_specs))
        except Exception as exc:
            self.failed.emit(str(exc))


class _ReconcileThread(QThread):
    done = Signal(object)
    failed = Signal(str)

    def __init__(self, runtime: ArbitrageTradeRuntime, client: OkxRestClient, parent=None):
        super().__init__(parent)
        self.runtime, self.client = runtime, client

    def run(self) -> None:
        try:
            path = _journal_path(self.runtime)
            content = path.read_bytes()
            data = json.loads(content.decode("utf-8"))
            if data.get("environment") != self.runtime.environment or not isinstance(data.get("orders"), list):
                raise ValueError("记录不完整或账户环境不一致")
            details = []
            for row in data["orders"]:
                status = self.client.get_order(
                    self.runtime.credentials, _build_strategy_config(row["inst_id"], self.runtime),
                    inst_id=row["inst_id"], ord_id=row.get("ord_id") or None,
                    cl_ord_id=row.get("cl_ord_id") or None, request_timeout=8,
                )
                if status.state.lower() not in _PairCloseThread.TERMINAL or status.filled_size is None:
                    raise ValueError(f"{row['inst_id']} 委托尚未确认终态，请先处理并重新核对")
                details.append(f"{row['inst_id']} {row['side']}：{status.state}，成交 {status.filled_size} 张")
            positions = self.client.get_positions(self.runtime.credentials, environment=self.runtime.environment,
                                                  inst_type="OPTION", prefer_cache=False)
            for inst in data.get("instruments", []):
                found = [p for p in positions if p.inst_id == inst and p.position != 0]
                details.append(f"{inst} 当前持仓：" + ("，".join(str(p.position) + " 张" for p in found) or "0 张"))
            self.done.emit((content, "\n".join(details)))
        except Exception as exc:
            self.failed.emit(str(exc))


class _PairCloseThread(QThread):
    log = Signal(str)
    done = Signal(bool, str)
    TERMINAL = {"filled", "canceled", "mmp_canceled"}

    def __init__(self, runtime: ArbitrageTradeRuntime, client: OkxRestClient,
                 instruments: tuple[str, str], directions: tuple[str, str],
                 batch_qty: Decimal, max_deviation: Decimal, max_unpaired: Decimal,
                 parent=None, *, total_qty: Decimal):
        super().__init__(parent)
        self.runtime, self.client = runtime, client
        self.instruments, self.directions = instruments, directions
        self.batch_qty, self.max_deviation, self.max_unpaired = batch_qty, max_deviation, max_unpaired
        self.total_qty = total_qty
        if not total_qty.is_finite() or total_qty <= 0 or not batch_qty.is_finite() or batch_qty <= 0:
            raise ValueError("目标平仓总张数和每批张数必须大于 0")
        self.stop_event = threading.Event()
        self.journal = _journal_path(runtime)
        self.account = runtime.credential_profile_name or runtime.credentials.profile_name or "未命名账户"

    def stop(self):
        self.stop_event.set()

    def _save(self, stage: str, orders: list[dict[str, str]]) -> None:
        payload = {"account": self.account, "environment": self.runtime.environment,
                   "instruments": self.instruments, "directions": self.directions,
                   "stage": stage, "orders": orders}
        tmp = self.journal.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.journal)

    def _position(self, inst_id: str, direction: str) -> tuple[Decimal, Decimal]:
        positions = self.client.get_positions(self.runtime.credentials, environment=self.runtime.environment,
                                              inst_type="OPTION", prefer_cache=False)
        same_instrument = [p for p in positions if p.inst_id == inst_id and p.position != 0]
        if len(same_instrument) > 1:
            raise RuntimeError(f"{inst_id} 有多个持仓记录，无法安全区分，暂停")
        matches = [p for p in same_instrument if _position_direction(p) == direction]
        if matches and matches[0].mgn_mode != self.runtime.trade_mode:
            raise RuntimeError(f"{inst_id} 保证金模式与当前账户设置不一致，暂停")
        qty = sum((abs(p.position) for p in matches), Decimal(0))
        avail = sum((abs(p.avail_position or Decimal(0)) for p in matches), Decimal(0))
        return qty, avail

    def _snapshot_leg(self, inst_id: str, direction: str, qty: Decimal | None = None) -> tuple[CloseOrderPlan, Instrument]:
        requested_qty = qty or self.batch_qty
        pos, avail = self._position(inst_id, direction)
        pending_errors: list[tuple[str, str]] = []
        pending = self.client.get_pending_orders(self.runtime.credentials, environment=self.runtime.environment,
                    inst_types=("OPTION",), limit=100, include_algo=False, errors=pending_errors)
        if pending_errors:
            raise RuntimeError(f"无法完整读取期权活动委托: {pending_errors}")
        if len(pending) >= 100:
            raise RuntimeError("期权活动委托达到查询上限，无法确认列表完整性，暂停")
        algo_errors: list[tuple[str, str]] = []
        complete_algo_types: set[str] = set()
        algo_pending = self.client._fetch_algo_orders(
            credentials=self.runtime.credentials,
            environment=self.runtime.environment,
            limit=100,
            history=False,
            errors=algo_errors,
            complete_types=complete_algo_types,
        )
        required_algo_types = {"conditional", "oco", "trigger", "move_order_stop"}
        if algo_errors or not required_algo_types.issubset(complete_algo_types):
            raise RuntimeError(
                f"算法委托视图不完整，暂停下单：errors={algo_errors}，"
                f"complete={sorted(complete_algo_types)}"
            )
        pending.extend(algo_pending)
        own = self.journal.exists()
        known_ids: set[str] = set()
        if own:
            try:
                saved = json.loads(self.journal.read_text(encoding="utf-8"))
                known_ids = {
                    str(value)
                    for x in saved.get("orders", [])
                    for value in (x.get("ord_id"), x.get("cl_ord_id"))
                    if value
                }
            except Exception as exc:
                raise RuntimeError(f"平仓 journal 损坏，暂停: {exc}") from exc
        other = [o for o in pending if o.inst_id == inst_id
                 and not ({str(o.order_id or ""), str(o.client_order_id or "")} & known_ids)]
        if other:
            raise RuntimeError(f"{inst_id} 存在其他活动委托，无法确认并发减仓量，暂停")
        own_remaining = sum((max(Decimal(0), (o.size or Decimal(0)) - (o.filled_size or Decimal(0)))
                             for o in pending if o.inst_id == inst_id), Decimal(0))
        # availPos can already reserve regular orders; cap by both independent
        # constraints without subtracting own order remainder from avail twice.
        net_capacity = remaining_capacity(pos, own_remaining)
        capacity = min(net_capacity, avail)
        if capacity < requested_qty:
            raise RuntimeError(f"{inst_id} 可平余量扣除活动委托后不足 {requested_qty} 张")
        instrument = self.client.get_instrument(inst_id)
        family = instrument.inst_family or "-".join(inst_id.split("-")[:2])
        payload = self.client._request("GET", "/api/v5/public/instruments",
                                       params={"instType": "OPTION", "instFamily": family, "instId": inst_id})
        rows = payload.get("data", [])
        spec = next((item for item in rows if item.get("instId") == inst_id), None)
        _validate_option_order_quantity(requested_qty, spec, inst_id)
        ticker = self.client.get_ticker(inst_id)
        book = self.client.get_order_book(inst_id, depth=5)
        mark, mark_ts = self.client.get_mark_price_snapshot(inst_id)
        if not ticker.raw.get("ts") or not book.raw.get("ts") or not mark_ts:
            raise RuntimeError(f"{inst_id} 行情缺少时间戳，暂停下单")
        now_ms = int(time.time() * 1000)
        if any(now_ms - int(ts) > 15000 or int(ts) - now_ms > 5000
               for ts in (ticker.raw["ts"], book.raw["ts"], mark_ts)):
            raise RuntimeError(f"{inst_id} 行情过期，暂停下单")
        side = "sell" if direction == "long" else "buy"
        raw = book.asks[0][0] if side == "sell" and book.asks else (book.bids[0][0] if book.bids else None)
        if raw is None or not instrument.tick_size:
            raise RuntimeError(f"{inst_id} 缺少盘口或价格精度")
        for order in pending:
            if order.inst_id != inst_id:
                continue
            if order.price is None or order.price <= 0:
                raise _QuoteNotReady(f"{inst_id} 活动挂单缺少价格，等待核对")
            if abs(order.price - raw) / raw * Decimal("100") > self.max_deviation:
                raise _QuoteNotReady(f"{inst_id} 已挂单偏离当前盘口过大，等待行情回到设定范围")
        price = snap_to_increment(raw, instrument.tick_size, "nearest")
        if price != raw:
            raise RuntimeError(f"{inst_id} 盘口价不符合合约价格精度，暂停下单")
        bands = self.client.get_option_tick_bands(family)
        valid_band = next((band for band in bands if band.min_price <= price
                           and (band.max_price is None or price < band.max_price)), None)
        if valid_band is None or valid_band.tick_size <= 0 or price % valid_band.tick_size != 0:
            raise RuntimeError(f"{inst_id} 盘口价不符合期权价格分档，暂停下单")
        leg = CloseLeg(inst_id, direction, pos, avail, book.bids[0][0] if book.bids else Decimal(0),
                       book.asks[0][0] if book.asks else Decimal(0), mark, self.max_deviation)
        try:
            plan = build_close_order(leg, qty=requested_qty)
        except ValueError as exc:
            raise _QuoteNotReady(str(exc)) from exc
        if plan.price != price:
            raise RuntimeError(f"{inst_id} 盘口价格发生变化，暂停下单")
        return CloseOrderPlan(plan.inst_id, plan.side, plan.qty, price), instrument

    def _status(self, row: dict[str, str]) -> OkxOrderStatus:
        return self.client.get_order(self.runtime.credentials,
            _build_strategy_config(row["inst_id"], self.runtime), inst_id=row["inst_id"],
            ord_id=row.get("ord_id") or None, cl_ord_id=row.get("cl_ord_id") or None, request_timeout=8)

    def run(self) -> None:
        orders: list[dict[str, str]] = []
        try:
            self.journal.parent.mkdir(parents=True, exist_ok=True)
            with self.journal.open("x", encoding="utf-8") as f: f.write("{}")
            next_pair = 1
            last_log = 0.0
            baseline: list[Decimal] | None = None
            await_drain = False
            while not self.stop_event.is_set():
                statuses: dict[str, OkxOrderStatus | None] = {}
                unknown = False
                for row in orders:
                    try:
                        status = self._status(row)
                        if (status.state.lower() not in self.TERMINAL | {"live", "partially_filled"}
                                or status.filled_size is None or status.filled_size < 0
                                or status.size is None or status.size != Decimal(row["qty"])
                                or status.filled_size > status.size):
                            raise RuntimeError("订单状态或成交数量不完整")
                        statuses[row["cl_ord_id"]] = status
                        row["state"] = status.state
                        row["filled"] = str(abs(status.filled_size or Decimal(0)))
                        if status.ord_id:
                            row["ord_id"] = status.ord_id
                    except Exception as exc:
                        unknown = True
                        statuses[row["cl_ord_id"]] = None
                        self.log.emit(f"订单状态未知 {row['cl_ord_id']}：{exc}；禁止追加委托")
                self._save("active_or_unknown", orders)

                fills = [Decimal(0), Decimal(0)]
                remaining = [Decimal(0), Decimal(0)]
                submitted = [Decimal(0), Decimal(0)]
                for row in orders:
                    idx = int(row["leg"])
                    status = statuses[row["cl_ord_id"]]
                    filled = abs(status.filled_size or Decimal(0)) if status else Decimal(row["filled"])
                    fills[idx] += filled
                    size = status.size if status and status.size is not None else Decimal(row["qty"])
                    if status is None or status.state.lower() not in self.TERMINAL:
                        remaining[idx] += max(Decimal(0), size - filled)
                    submitted[idx] += filled + (
                        max(Decimal(0), size - filled)
                        if status is None or status.state.lower() not in self.TERMINAL else Decimal(0)
                    )
                unpaired_filled = abs(fills[0] - fills[1])
                if unpaired_filled:
                    self.log.emit(
                        f"双腿累计成交暂不匹配，A/B 成交 {fills[0]}/{fills[1]} 张；暂停新增批次，只监控已有委托。"
                    )
                terminal_rows = bool(orders) and all(
                    statuses[row["cl_ord_id"]] is not None
                    and statuses[row["cl_ord_id"]].state.lower() in self.TERMINAL
                    for row in orders
                )
                if any(status is not None and status.state.lower() in {"canceled", "mmp_canceled"}
                       for status in statuses.values()):
                    raise RuntimeError("订单被撤销，停止追加并核对两腿成交")
                if any(amount >= self.max_unpaired for amount in remaining):
                    await_drain = True
                if await_drain and not any(remaining) and not unknown:
                    await_drain = False
                if terminal_rows and unpaired_filled:
                    raise RuntimeError(f"所有在途委托已终结但累计成交不对称：{fills}，停止自动执行")
                if terminal_rows and all(
                    statuses[row["cl_ord_id"]].state.lower() in {"canceled", "mmp_canceled"}
                    for row in orders
                ) and not any(fills):
                    raise RuntimeError("全部委托已终结且未成交；停止自动重挂，防止重复提交")

                pos_a, _ = self._position(self.instruments[0], self.directions[0])
                pos_b, _ = self._position(self.instruments[1], self.directions[1])
                if baseline is None:
                    baseline = [pos_a, pos_b]
                    if min(pos_a, pos_b) < self.total_qty:
                        raise RuntimeError("本次目标数量超过至少一腿当前真实持仓")
                    self._save("started", orders)
                if (fills[0] == self.total_qty and fills[1] == self.total_qty
                        and not any(remaining) and not unknown):
                    # A successful order response is not enough: reconcile both
                    # account positions against the actual cumulative fills.
                    deadline = time.monotonic() + 60
                    reconciled = False
                    while time.monotonic() < deadline and not self.stop_event.is_set():
                        now_a, _ = self._position(self.instruments[0], self.directions[0])
                        now_b, _ = self._position(self.instruments[1], self.directions[1])
                        if now_a == baseline[0] - self.total_qty and now_b == baseline[1] - self.total_qty:
                            reconciled = True
                            break
                        time.sleep(1)
                    if not reconciled:
                        raise RuntimeError("订单成交达到目标，但持仓未能与基线及成交量一致；journal 保留")
                    self.journal.unlink(missing_ok=True)
                    self.done.emit(True, f"两腿各确认平仓 {self.total_qty} 张，持仓复核一致。")
                    return

                remaining_target = min(self.total_qty - submitted[0], self.total_qty - submitted[1])
                next_qty = min(self.batch_qty, remaining_target)
                if (next_qty > 0 and not unknown and not unpaired_filled and not await_drain and can_add_close_pair(
                    left_open_remaining=remaining[0], right_open_remaining=remaining[1],
                    per_leg_limit=self.max_unpaired, batch_qty=next_qty,
                )):
                    try:
                        for inst_id, direction in zip(self.instruments, self.directions):
                            self._snapshot_leg(inst_id, direction, qty=next_qty)
                    except _QuoteNotReady as exc:
                        if time.monotonic() - last_log >= 10:
                            last_log = time.monotonic()
                            self.log.emit(f"等待盘口：{exc}")
                        time.sleep(1)
                        continue
                    pair_id = str(next_pair)
                    next_pair += 1
                    for index in range(2):
                        if self.stop_event.is_set():
                            raise RuntimeError("收到停止请求，停止提交新委托")
                        # Freshly verify this leg's position, pending orders, book and mark
                        # immediately before each API call.
                        plan, instrument = self._snapshot_leg(
                            self.instruments[index], self.directions[index], qty=next_qty
                        )
                        if self.stop_event.is_set():
                            raise RuntimeError("收到停止请求，停止提交新委托")
                        row = {"pair_id": pair_id, "leg": str(index), "inst_id": plan.inst_id,
                               "cl_ord_id": new_custom_order_id("opclose"), "ord_id": "",
                               "side": plan.side, "qty": str(plan.qty), "price": str(plan.price),
                               "filled": "0", "state": "submitting"}
                        orders.append(row)
                        self._save("placing", orders)
                        result = self.client.place_simple_order(
                            self.runtime.credentials,
                            _build_strategy_config(plan.inst_id, self.runtime),
                            inst_id=plan.inst_id, side=plan.side, size=plan.qty,
                            ord_type="post_only", price=plan.price,
                            cl_ord_id=row["cl_ord_id"], instrument=instrument,
                        )
                        if getattr(result, "s_code", "0") not in {None, "", "0"}:
                            row["state"] = "rejected"
                            self._save("rejected", orders)
                            raise RuntimeError(f"OKX 拒绝订单 {row['cl_ord_id']}：sCode={result.s_code}")
                        row["ord_id"] = result.ord_id
                        row["state"] = "live"
                        self._save("active", orders)
                    self.log.emit(
                        f"配对批次 {pair_id} 已提交；每腿未成交上限 {self.max_unpaired} 张，"
                        "两腿成交不匹配时暂停追加；不会市价补腿。"
                    )
                elif time.monotonic() - last_log >= 10:
                    last_log = time.monotonic()
                    self.log.emit(
                        f"等待成交/容量：每腿在途剩余 {remaining[0]}/{remaining[1]} 张，"
                        f"上限 {self.max_unpaired} 张。"
                    )
                time.sleep(1)

            # Stop path: request cancellation for all known nonterminal orders and
            # retain the journal regardless of acknowledgements for explicit recovery.
            if not orders:
                self.journal.unlink(missing_ok=True)
                self.done.emit(False, "已停止，本次没有提交委托。")
                return
            for row in orders:
                try:
                    status = self._status(row)
                    if status.state.lower() not in self.TERMINAL:
                        self.client.cancel_order(self.runtime.credentials,
                            _build_strategy_config(row["inst_id"], self.runtime),
                            inst_id=row["inst_id"], ord_id=row.get("ord_id") or None,
                            cl_ord_id=row.get("cl_ord_id") or None, request_timeout=8)
                except Exception as exc:
                    self.log.emit(f"停止时撤单状态未知 {row['cl_ord_id']}：{exc}")
            if self.journal.exists():
                self._save("stopped_needs_reconciliation", orders)
            self.done.emit(False, "已停止新增批次并请求撤销活动订单；请核对订单终态与双腿持仓，journal 保留。")
        except FileExistsError:
            self.done.emit(False, f"发现未核对的期权平仓记录，禁止提交：{self.journal}")
        except Exception as exc:
            if not orders:
                self.journal.unlink(missing_ok=True)
                self.done.emit(False, f"已暂停：{exc}。本次没有提交委托。")
                return
            # If a leg is rejected or a request is uncertain, do not retry it.
            # Best-effort cancel every order whose status can be read, but retain
            # the journal until a separate reconciliation confirms both legs.
            for row in orders:
                try:
                    status = self._status(row)
                    row["state"] = status.state
                    row["filled"] = str(abs(status.filled_size or Decimal(0)))
                    if status.ord_id:
                        row["ord_id"] = status.ord_id
                    if status.state.lower() not in self.TERMINAL:
                        self.client.cancel_order(self.runtime.credentials,
                            _build_strategy_config(row["inst_id"], self.runtime),
                            inst_id=row["inst_id"], ord_id=row.get("ord_id") or None,
                            cl_ord_id=row.get("cl_ord_id") or None, request_timeout=8)
                except Exception as cancel_exc:
                    self.log.emit(f"异常处置时订单状态/撤单未知 {row['cl_ord_id']}：{cancel_exc}")
            if self.journal.exists(): self._save("unknown_or_unpaired", orders)
            self.done.emit(False, f"已暂停：{exc}。请先核对 OKX 订单与两腿持仓；journal 保留。")


class OptionPairCloseQtWindow(QDialog):
    def __init__(self, *, profile_name: str = "", parent=None):
        super().__init__(parent)
        apply_qt_window_icon(self)
        self.setWindowTitle("双腿期权平仓")
        self.resize(850, 570)
        self.profile_name = profile_name
        self.client = OkxRestClient()
        self.positions: dict[str, OkxPosition] = {}
        self.order_specs: dict[str, dict[str, str]] = {}
        self.worker: _PairCloseThread | None = None
        self.refresh_worker: _RefreshThread | None = None
        self.reconcile_worker: _ReconcileThread | None = None
        layout = QVBoxLayout(self)
        layout.addWidget(QLabel("双腿期权平仓"))
        self.account_label = QLabel("账户：未连接")
        layout.addWidget(self.account_label)
        warning = QLabel("期权 post-only 委托不受交易所 reduceOnly 保护。提交前会复核持仓和活动委托；外部并发成交仍可能导致反向持仓。单腿成交或状态未知时暂停，不会市价补腿。")
        warning.setWordWrap(True)
        layout.addWidget(warning)
        self.left = QComboBox(); self.right = QComboBox()
        legs = QHBoxLayout()
        for title, combo in (("左侧期权", self.left), ("右侧期权", self.right)):
            panel = QGroupBox(title)
            panel_layout = QVBoxLayout(panel)
            panel_layout.addWidget(QLabel("选择要平仓的期权持仓"))
            panel_layout.addWidget(combo)
            legs.addWidget(panel)
        layout.addLayout(legs)
        self.settings_dialog = QDialog(self)
        self.settings_dialog.setWindowTitle("双腿平仓设置")
        settings_layout = QVBoxLayout(self.settings_dialog)
        form = QFormLayout()
        self.deviation = QLineEdit("5"); self.max_unpaired = QLineEdit("1")
        self.total_qty = QLineEdit("1")
        self.batch_qty = QLineEdit("1")
        form.addRow("本次每腿平仓总张数", self.total_qty)
        form.addRow("每批每腿张数", self.batch_qty)
        form.addRow("盘口偏离标记价上限(%)", self.deviation)
        form.addRow("每腿未成交挂单上限(张)", self.max_unpaired)
        settings_layout.addLayout(form)
        settings_buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Close)
        settings_buttons.rejected.connect(self.settings_dialog.close)
        settings_layout.addWidget(settings_buttons)
        self.spec_label = QLabel("请先刷新并选择两腿持仓")
        self.spec_label.setWordWrap(True)
        layout.addWidget(self.spec_label)
        settings_button = QPushButton("平仓设置")
        settings_button.clicked.connect(self.settings_dialog.show)
        layout.addWidget(settings_button)
        self.left.currentIndexChanged.connect(self._update_order_specs)
        self.right.currentIndexChanged.connect(self._update_order_specs)
        row = QHBoxLayout(); self.refresh = QPushButton("刷新持仓"); self.refresh.clicked.connect(self.reload)
        row.addWidget(self.refresh)
        self.reconcile = QPushButton("核对遗留委托"); self.reconcile.clicked.connect(self.reconcile_journal)
        row.addWidget(self.reconcile); self.status = QLabel("准备中"); row.addWidget(self.status, 1); layout.addLayout(row)
        self.log = QTextEdit(); self.log.setReadOnly(True); layout.addWidget(self.log, 1)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Close)
        self.start = buttons.addButton("开始平仓", QDialogButtonBox.ButtonRole.ActionRole)
        self.stop = buttons.addButton("停止", QDialogButtonBox.ButtonRole.DestructiveRole); self.stop.setEnabled(False)
        self.start.clicked.connect(self.start_close); self.stop.clicked.connect(self.stop_close)
        buttons.rejected.connect(self.close); layout.addWidget(buttons)
        self.reload()

    def reload(self):
        if self.worker and self.worker.isRunning(): return
        runtime = load_runtime(self.profile_name or None)
        if runtime is None: self.status.setText("API Profile 不可用"); return
        self._runtime_snapshot = runtime
        self.account_label.setText(f"账户：{runtime.credential_profile_name or runtime.credentials.profile_name or '当前账户'} | {runtime.environment}")
        self.refresh.setEnabled(False); self.status.setText("读取持仓...")
        self.refresh_worker = _RefreshThread(runtime, self.client, self)
        self.refresh_worker.done.connect(self._apply_refresh)
        self.refresh_worker.failed.connect(lambda m: self.status.setText(m))
        self.refresh_worker.finished.connect(lambda: self.refresh.setEnabled(True))
        self.refresh_worker.start()

    def _apply_refresh(self, result: _Refresh):
        self.positions = {f"{p.inst_id}|{_position_direction(p)}": p for p in result.positions}
        self.order_specs = result.order_specs
        self.start.setEnabled(bool(self.positions) and not _journal_path(self._runtime_snapshot).exists())
        for combo in (self.left, self.right):
            previous = combo.currentData(); combo.clear()
            for key, p in self.positions.items():
                qty = abs(p.position)
                ticker = result.tickers.get(p.inst_id)
                bid = format_decimal(ticker.bid) if ticker and ticker.bid else "—"
                ask = format_decimal(ticker.ask) if ticker and ticker.ask else "—"
                mark = format_decimal(ticker.mark) if ticker and ticker.mark else "—"
                combo.addItem(f"{p.inst_id} | {'多' if _position_direction(p)=='long' else '空'} | {qty} 张 | 买一 {bid} 卖一 {ask} 标记 {mark}", key)
            idx = combo.findData(previous)
            if idx >= 0: combo.setCurrentIndex(idx)
        self.status.setText(f"已读取 {len(self.positions)} 个期权持仓")
        self._update_order_specs()

    def _update_order_specs(self, *_args):
        lines = []
        for label, combo in (("左腿", self.left), ("右腿", self.right)):
            position = self.positions.get(str(combo.currentData()))
            spec = self.order_specs.get(position.inst_id) if position else None
            if not spec:
                lines.append(f"{label}：合约规格未取得")
                continue
            lines.append(f"{label} {position.inst_id}：最小 {spec.get('minSz') or '—'} 张，步长 {spec.get('lotSz') or '—'} 张，单笔上限 {spec.get('maxLmtSz') or '—'} 张")
        self.spec_label.setText("\n".join(lines))

    def start_close(self):
        if self.worker and self.worker.isRunning(): return
        runtime = load_runtime(self.profile_name or None)
        if runtime is None: self.status.setText("API Profile 不可用"); return
        snapshot = getattr(self, "_runtime_snapshot", None)
        if snapshot is None or runtime.environment != snapshot.environment or runtime.credentials != snapshot.credentials:
            QMessageBox.warning(self, "账户已切换", "账户信息已变化，请重新刷新持仓。"); return
        a, b = self.positions.get(str(self.left.currentData())), self.positions.get(str(self.right.currentData()))
        if not a or not b or a.inst_id == b.inst_id:
            QMessageBox.warning(self, "双腿选择", "请选择两个不同合约的期权持仓。"); return
        try:
            deviation = Decimal(self.deviation.text()); ceiling = Decimal(self.max_unpaired.text()); total = Decimal(self.total_qty.text()); batch = Decimal(self.batch_qty.text())
            if not all(value.is_finite() and value > 0 for value in (deviation, ceiling, total, batch)):
                raise ValueError("各项参数必须是大于 0 的有效数字")
            if batch > total or batch > ceiling:
                raise ValueError("每批张数不能超过总张数或每腿未成交挂单上限")
            remainder = total % batch
            for position in (a, b):
                spec = self.order_specs.get(position.inst_id)
                _validate_option_order_quantity(batch, spec, position.inst_id)
                if remainder:
                    _validate_option_order_quantity(remainder, spec, position.inst_id)
            if any(p.avail_position is None or abs(p.avail_position) < total for p in (a, b)):
                raise ValueError("本次总张数超过一腿的可平数量，请刷新持仓后重新输入。")
        except Exception as exc:
            QMessageBox.warning(self, "参数错误", str(exc)); return
        if _journal_path(runtime).exists():
            QMessageBox.warning(self, "存在遗留委托", f"请先人工核对遗留记录：\n{_journal_path(runtime)}"); return
        if QMessageBox.question(self, "确认平仓", f"每腿最多平 {format_decimal(total)} 张，每批每腿 {format_decimal(batch)} 张，未成交上限 {format_decimal(ceiling)} 张。\n{a.inst_id}：{'卖出' if _position_direction(a)=='long' else '买入'}\n{b.inst_id}：{'卖出' if _position_direction(b)=='long' else '买入'}\n期权不支持交易所 reduceOnly，外部并发有反向风险。确认？") != QMessageBox.StandardButton.Yes: return
        self.worker = _PairCloseThread(runtime, self.client, (a.inst_id, b.inst_id),
            (_position_direction(a), _position_direction(b)), batch, deviation, ceiling, self, total_qty=total)
        self.worker.log.connect(self.log.append); self.worker.done.connect(self._finished)
        self.start.setEnabled(False); self.stop.setEnabled(True); self.worker.start()

    def stop_close(self):
        if self.worker: self.worker.stop()

    def reconcile_journal(self):
        if self.worker and self.worker.isRunning(): return
        runtime = load_runtime(self.profile_name or None)
        if runtime is None or not _journal_path(runtime).exists():
            self.status.setText("当前账户没有遗留记录"); return
        if self.reconcile_worker and self.reconcile_worker.isRunning(): return
        self.reconcile.setEnabled(False)
        self.reconcile_worker = _ReconcileThread(runtime, self.client, self)
        self.reconcile_worker.done.connect(lambda result, account=runtime: self._finish_reconcile(account, result))
        self.reconcile_worker.failed.connect(lambda message: QMessageBox.warning(self, "核对未完成", message))
        self.reconcile_worker.finished.connect(lambda: self.reconcile.setEnabled(True))
        self.reconcile_worker.start()

    def _finish_reconcile(self, runtime, result):
        current = load_runtime(self.profile_name or None)
        if current is None or current.credentials != runtime.credentials or current.environment != runtime.environment:
            QMessageBox.warning(self, "账户已变化", "账户已变化，请重新核对。"); return
        content, details = result
        if QMessageBox.question(self, "确认核对结果", f"{details or '记录中没有订单'}\n\n已确认所有列出的订单终态。确认解除本账户的暂停记录？") != QMessageBox.StandardButton.Yes:
            return
        path = _journal_path(runtime)
        try:
            if path.read_bytes() != content:
                raise ValueError("记录在核对期间变化，请重新核对")
            path.unlink()
        except Exception as exc:
            QMessageBox.warning(self, "解除失败", str(exc)); return
        self.status.setText("遗留订单已核对，请刷新持仓后重新设置。")
        self.reload()

    def _finished(self, ok: bool, message: str):
        self.status.setText(message); self.log.append(message); self.start.setEnabled(False); self.stop.setEnabled(False)

    def apply_workspace_profile(self, profile_name: str):
        if self.worker and self.worker.isRunning():
            if profile_name != self.profile_name:
                self.worker.stop()
                self.status.setText("账户已切换，正在停止并核对原账户委托。")
            return
        self.profile_name = profile_name; self.reload()

    def closeEvent(self, event):
        if self.worker and self.worker.isRunning():
            self.worker.stop()
            self.status.setText("正在请求撤单并核对订单终态；完成前不能关闭窗口。")
            event.ignore()
            return
        if self.refresh_worker and self.refresh_worker.isRunning():
            event.ignore()
            return
        if self.reconcile_worker and self.reconcile_worker.isRunning():
            event.ignore()
            return
        event.accept()

