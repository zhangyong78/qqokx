from __future__ import annotations

import threading
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Callable

from PySide6.QtCore import QObject, QTimer, Signal, Slot

from okx_quant.arbitrage.models import ArbitrageTradeRuntime
from okx_quant.account_equity import record_account_equity
from okx_quant.okx_client import OkxAccountOverview, OkxOrderStatus, OkxPosition, OkxRestClient, OkxTradeOrderItem
from okx_quant.ui_shell import _build_position_instrument_map, _build_position_ticker_map, _build_upl_usdt_price_map
from roll_terminal_qt.order_service import OrderFeedThread, OrderStatusView


def _enqueue_account_fill_notifications(
    profile_name: str,
    environment: str,
    orders: list[OrderStatusView],
    *,
    queue: object | None = None,
) -> None:
    """Queue confirmed account-order fills; the queue deduplicates repeated WS snapshots."""
    from okx_quant.trade_notifications import TradeNotificationQueue

    target_queue = queue or TradeNotificationQueue()
    for order in orders:
        if str(getattr(order, "state", "") or "").strip().lower() != "filled":
            continue
        raw = order.raw if isinstance(order.raw, dict) else {}
        order_id = str(order.ord_id or order.client_order_id or raw.get("algoId") or "").strip()
        if not order_id:
            continue
        fill_size = str(order.filled_size if order.filled_size is not None else order.size or "-")
        update_time = str(order.update_time or order.created_time or "")
        source_kind = str(raw.get("_source_kind") or "normal").strip().lower()
        source_label = "条件/算法委托" if source_kind == "algo" else "普通委托"
        try:
            target_queue.enqueue(
                event_id=f"account-fill:{source_kind}:{order_id}:{fill_size}:{update_time}",
                plan_id=f"account:{profile_name}:{source_kind}:{order_id}",
                kind="filled",
                payload={
                    "source": "account_order_update",
                    "profile": profile_name,
                    "environment": environment,
                    "inst_id": order.inst_id,
                    "order_id": order_id,
                    "status": "已成交",
                    "filled_size": fill_size,
                    "average_price": str(order.avg_price or "-") ,
                    "message": f"{source_label} | {order.side or '-'} {order.ord_type or '-'} | 持仓方向 {order.pos_side or '-'}",
                },
                eligible=True,
            )
        except Exception:
            # Trade updates must not be interrupted by a local notification-store failure.
            continue


@dataclass(frozen=True)
class AccountRealtimeSnapshot:
    profile_name: str
    environment: str
    positions: tuple[OkxPosition, ...]
    orders: tuple[OrderStatusView, ...]
    account: OkxAccountOverview | object | None
    generation: int
    source: str
    position_instruments: dict[str, object] = field(default_factory=dict)
    position_tickers: dict[str, object] = field(default_factory=dict)
    upl_usdt_prices: dict[str, object] = field(default_factory=dict)
    account_updated_at: datetime | None = None


class RealtimeAccountStore(QObject):
    """Qt-owned account state with WS-first updates and bounded REST reconciliation."""

    snapshot_ready = Signal(object)
    status_changed = Signal(str)
    _reconcile_completed = Signal(int, str, object)
    _reconcile_progress = Signal(int, str, object)
    _public_data_completed = Signal(int, int, object)
    _cache_completed = Signal(int, object)
    _event_received = Signal(int, str, int)

    def __init__(
        self,
        *,
        client: OkxRestClient | object | None = None,
        coalesce_ms: int = 100,
        reconcile_seconds: int = 60,
        parent: QObject | None = None,
    ) -> None:
        super().__init__(parent)
        self._client = client or OkxRestClient()
        self._coalesce_ms = max(0, int(coalesce_ms))
        self._generation = 0
        self._runtime: ArbitrageTradeRuntime | object | None = None
        self._profile_name = ""
        self._environment = ""
        self._positions: list[OkxPosition] = []
        self._orders: list[OrderStatusView] = []
        self._account: OkxAccountOverview | object | None = None
        self._account_updated_at: datetime | None = None
        self._position_instruments: dict[str, object] = {}
        self._position_tickers: dict[str, object] = {}
        self._upl_usdt_prices: dict[str, object] = {}
        self._source = "startup"
        self._ws_revision = 0
        self._unsubscribers: list[Callable[[], None]] = []
        self._reconcile_in_flight = False
        self._public_data_in_flight = False
        self._reconcile_private_done = False
        self._next_reconcile_id = 0
        self._active_reconcile_id = 0
        self._public_started_event = threading.Event()
        self._public_completed_reconcile_id = -1
        self._reconcile_failed_waiting_retry = False
        self._reconcile_retry_pending = False
        self._cache_in_flight = False
        self._pending_cache_refresh = False
        self._emit_timer = QTimer(self)
        self._emit_timer.setSingleShot(True)
        self._emit_timer.timeout.connect(self._emit_snapshot)
        self._cache_refresh_timer = QTimer(self)
        self._cache_refresh_timer.setSingleShot(True)
        self._cache_refresh_timer.timeout.connect(self._start_cache_worker)
        self._reconcile_timer = QTimer(self)
        self._reconcile_timer.setInterval(max(1, int(reconcile_seconds)) * 1000)
        self._reconcile_timer.timeout.connect(lambda: self.request_reconcile("safety"))
        self._reconcile_retry_delay = 5
        self._reconcile_retry_timer = QTimer(self)
        self._reconcile_retry_timer.setSingleShot(True)
        self._reconcile_retry_timer.timeout.connect(self._retry_reconcile_when_ready)
        self._reconcile_completed.connect(self._apply_reconcile_result)
        self._reconcile_progress.connect(self._apply_reconcile_progress)
        self._public_data_completed.connect(self._apply_public_data_result)
        self._cache_completed.connect(self._apply_cache_result)
        self._event_received.connect(self._queue_cache_refresh)

    def set_reconcile_interval_seconds(self, seconds: int) -> None:
        """Adjust the safety REST cadence without restarting account streams."""
        interval_ms = max(1, int(seconds)) * 1000
        if self._reconcile_timer.interval() == interval_ms:
            return
        self._reconcile_timer.setInterval(interval_ms)

    def start(self, runtime: ArbitrageTradeRuntime | object) -> None:
        self.stop()
        self._generation += 1
        self._runtime = runtime
        self._profile_name = str(getattr(getattr(runtime, "credentials", None), "profile_name", "") or "").strip()
        self._environment = str(getattr(runtime, "environment", "") or "").strip()
        self._positions = []
        self._orders = []
        self._account = None
        self._account_updated_at = None
        self._position_instruments = {}
        self._position_tickers = {}
        self._upl_usdt_prices = {}
        self._source = "startup"
        self._ws_revision = 0
        self._subscribe_ws_updates(self._generation)
        self._reconcile_timer.start()
        self.request_reconcile("startup")

    def stop(self) -> None:
        runtime = self._runtime
        self._generation += 1
        self._reconcile_timer.stop()
        self._reconcile_retry_timer.stop()
        self._reconcile_retry_delay = 5
        self._emit_timer.stop()
        self._cache_refresh_timer.stop()
        self._reconcile_in_flight = False
        self._public_data_in_flight = False
        self._reconcile_private_done = False
        self._public_started_event = threading.Event()
        self._public_completed_reconcile_id = self._active_reconcile_id
        self._reconcile_failed_waiting_retry = False
        self._reconcile_retry_pending = False
        self._cache_in_flight = False
        self._pending_cache_refresh = False
        for unsubscribe in self._unsubscribers:
            try:
                unsubscribe()
            except Exception:
                pass
        self._unsubscribers.clear()
        if runtime is not None:
            self._stop_profile_websockets_in_background(runtime)
        self._runtime = None
        self._profile_name = ""
        self._environment = ""

    def _stop_profile_websockets_in_background(self, runtime: object) -> None:
        credentials = getattr(runtime, "credentials", None)
        environment = str(getattr(runtime, "environment", "") or "")
        if credentials is None:
            return
        detach_profile_websockets = getattr(self._client, "detach_profile_websockets", None)
        try:
            if callable(detach_profile_websockets):
                connections = tuple(detach_profile_websockets(credentials, environment=environment) or ())
                if connections:
                    threading.Thread(
                        target=self._stop_detached_websockets,
                        args=(connections,),
                        daemon=True,
                        name="qt-account-ws-stop",
                    ).start()
                return
            close_profile_websockets = getattr(self._client, "close_profile_websockets", None)
            if callable(close_profile_websockets):
                threading.Thread(
                    target=close_profile_websockets,
                    kwargs={"credentials": credentials, "environment": environment},
                    daemon=True,
                    name="qt-account-ws-stop",
                ).start()
        except Exception as exc:  # noqa: BLE001
            self.status_changed.emit(f"关闭旧 API WS 失败：{exc}")

    @staticmethod
    def _stop_detached_websockets(connections: tuple[object, ...]) -> None:
        for connection in connections:
            try:
                stop = getattr(connection, "stop", None)
                if callable(stop):
                    stop()
            except Exception:
                continue

    def start_if_needed(self, runtime: ArbitrageTradeRuntime | object) -> None:
        profile_name = str(getattr(getattr(runtime, "credentials", None), "profile_name", "") or "").strip()
        environment = str(getattr(runtime, "environment", "") or "").strip()
        if self._runtime is not None and profile_name == self._profile_name and environment == self._environment:
            return
        self.start(runtime)

    def snapshot_for(self, *, profile_name: str, environment: str) -> AccountRealtimeSnapshot | None:
        if (
            str(profile_name or "").strip() != self._profile_name
            or str(environment or "").strip() != self._environment
            or self._runtime is None
        ):
            return None
        return AccountRealtimeSnapshot(
            profile_name=self._profile_name,
            environment=self._environment,
            positions=tuple(self._positions),
            orders=tuple(self._orders),
            account=self._account,
            generation=self._generation,
            source=self._source,
            position_instruments=dict(self._position_instruments),
            position_tickers=dict(self._position_tickers),
            upl_usdt_prices=dict(self._upl_usdt_prices),
            account_updated_at=self._account_updated_at,
        )

    def request_reconcile(self, reason: str) -> None:
        if self._runtime is None or self._reconcile_in_flight or self._public_data_in_flight:
            return
        self._reconcile_retry_timer.stop()
        self._reconcile_in_flight = True
        self._public_data_in_flight = True
        self._reconcile_private_done = False
        self._next_reconcile_id += 1
        self._active_reconcile_id = self._next_reconcile_id
        self._public_started_event = threading.Event()
        self._public_completed_reconcile_id = -1
        generation = self._generation
        runtime = self._runtime
        thread = threading.Thread(
            target=self._run_reconcile_worker,
            args=(generation, str(reason or "manual"), runtime, self._active_reconcile_id, self._public_started_event),
            daemon=True,
            name="qt-account-reconcile",
        )
        thread.start()

    @Slot()
    def _retry_reconcile_when_ready(self) -> None:
        if not self._reconcile_failed_waiting_retry:
            return
        if self._reconcile_in_flight or self._public_data_in_flight:
            self._reconcile_retry_pending = True
            return
        self._reconcile_retry_pending = False
        self._reconcile_failed_waiting_retry = False
        self.request_reconcile("recovery")

    def _subscribe_ws_updates(self, generation: int) -> None:
        runtime = self._runtime
        if runtime is None:
            return
        credentials = getattr(runtime, "credentials", None)
        environment = str(getattr(runtime, "environment", "") or "")
        if credentials is None:
            return

        def _listener(channel: str, version: int) -> None:
            self._event_received.emit(generation, str(channel), int(version))

        for subscribe in (
            getattr(self._client, "add_private_update_listener", None),
            getattr(self._client, "add_algo_order_update_listener", None),
        ):
            if not callable(subscribe):
                continue
            try:
                unsubscribe = subscribe(credentials, environment=environment, listener=_listener)
            except Exception:
                continue
            if callable(unsubscribe):
                self._unsubscribers.append(unsubscribe)

    def _run_reconcile_worker(self, generation: int, reason: str, runtime: object, reconcile_id: int | None = None, public_started: threading.Event | None = None) -> None:
        reconcile_id = self._active_reconcile_id if reconcile_id is None else reconcile_id
        public_started = self._public_started_event if public_started is None else public_started
        started_ws_revision = self._ws_revision
        try:
            credentials = getattr(runtime, "credentials")
            environment = str(getattr(runtime, "environment", "") or "")
            positions: list[OkxPosition] = []
            for inst_type in ("FUTURES", "SWAP", "OPTION"):
                positions.extend(
                    self._client.get_positions(
                        credentials,
                        environment=environment,
                        inst_type=inst_type,
                        prefer_cache=False,
                    )
                )
            self._reconcile_progress.emit(generation, reason, {
                "started_ws_revision": started_ws_revision,
                "reconcile_id": reconcile_id,
                "positions": positions,
            })
            public_thread = threading.Thread(
                target=self._run_public_data_worker,
                args=(generation, reconcile_id, positions),
                daemon=True,
                name="qt-account-public-data",
            )
            public_thread.start()
            if public_started is not None:
                public_started.set()
            account = self._client.get_account_overview(credentials, environment=environment, prefer_cache=False)
            account_updated_at = datetime.now(timezone.utc)
            equity_error = ""
            try:
                record_account_equity(
                    str(getattr(credentials, "profile_name", "") or ""), environment, account,
                    sampled_at=account_updated_at,
                )
            except Exception as exc:
                equity_error = f"权益快照保存失败：{exc}"
            pending_orders = self._client.get_pending_orders(
                credentials,
                environment=environment,
                limit=80,
                include_algo=True,
            )
            try:
                pending_order_instruments = _build_position_instrument_map(self._client, list(pending_orders))
            except Exception:
                pending_order_instruments = {}
            private_result = {
                "started_ws_revision": started_ws_revision,
                "reconcile_id": reconcile_id,
                "positions": positions,
                "account": account,
                "account_updated_at": account_updated_at,
                "equity_error": equity_error,
                "pending_orders": pending_orders,
                "pending_order_instruments": pending_order_instruments,
            }
            # Publish the slow-changing private REST state before fetching public
            # metadata and quotes, which may each require several serial requests.
            self._reconcile_progress.emit(generation, reason, private_result)
            self._reconcile_completed.emit(
                generation,
                reason,
                {
                    "started_ws_revision": started_ws_revision,
                    "reconcile_id": reconcile_id,
                    "positions": positions,
                    "account": account,
                    "account_updated_at": account_updated_at,
                    "equity_error": equity_error,
                    "pending_orders": pending_orders,
                    "pending_order_instruments": pending_order_instruments,
                },
            )
        except Exception as exc:  # noqa: BLE001
            self._reconcile_completed.emit(generation, reason, {"reconcile_id": reconcile_id, "error": exc})

    def _run_public_data_worker(self, generation: int, reconcile_id: int, positions: list[OkxPosition]) -> None:
        try:
            try:
                prices = _build_upl_usdt_price_map(self._client, positions)
            except Exception:
                prices = {}
            self._public_data_completed.emit(generation, reconcile_id, {"positions": positions, "upl_usdt_prices": prices})
            try:
                instruments = _build_position_instrument_map(self._client, positions)
            except Exception:
                instruments = {}
            self._public_data_completed.emit(generation, reconcile_id, {"positions": positions, "position_instruments": instruments})
            try:
                tickers = _build_position_ticker_map(self._client, positions)
            except Exception:
                tickers = {}
            self._public_data_completed.emit(generation, reconcile_id, {"positions": positions, "position_tickers": tickers, "done": True})
        except Exception as exc:  # noqa: BLE001
            self._public_data_completed.emit(generation, reconcile_id, {"error": exc, "done": True})

    @Slot(int, int, object)
    def _apply_public_data_result(self, generation: int, reconcile_id: int, result: object) -> None:
        if generation != self._generation or reconcile_id != self._active_reconcile_id:
            return
        if isinstance(result, dict) and result.get("done"):
            self._public_data_in_flight = False
            self._public_completed_reconcile_id = reconcile_id
        elif isinstance(result, dict):
            self._public_data_in_flight = True
        if isinstance(result, dict):
            current_ids = {getattr(p, "inst_id", None) for p in self._positions}
            result_ids = {getattr(p, "inst_id", None) for p in result.get("positions", [])}
            if result_ids == current_ids and None not in current_ids:
                for key, attr in (
                    ("upl_usdt_prices", "_upl_usdt_prices"),
                    ("position_instruments", "_position_instruments"),
                    ("position_tickers", "_position_tickers"),
                ):
                    value = result.get(key)
                    if value:
                        if key == "position_instruments":
                            getattr(self, attr).update(value)
                        else:
                            setattr(self, attr, dict(value))
                self._schedule_emit()
        self._finish_reconcile_if_ready()

    def _finish_reconcile_if_ready(self) -> None:
        if self._reconcile_private_done and not self._public_data_in_flight:
            self._reconcile_in_flight = False
            if self._reconcile_retry_pending and self._reconcile_failed_waiting_retry and self._runtime is not None:
                self._reconcile_retry_pending = False
                self._reconcile_retry_timer.start(0)

    @Slot(int, str, object)
    def _apply_reconcile_progress(self, generation: int, _reason: str, result: object) -> None:
        if generation != self._generation or not isinstance(result, dict):
            return
        if int(result.get("reconcile_id", self._active_reconcile_id)) != self._active_reconcile_id:
            return
        if int(result.get("started_ws_revision", self._ws_revision)) != self._ws_revision:
            return
        positions = result.get("positions")
        if positions is not None:
            self._positions = list(positions)
        if "account" in result:
            self._account = result["account"]
            self._account_updated_at = result.get("account_updated_at")
            self._orders = self._views_from_pending_orders(list(result.get("pending_orders") or []))
            self._source = "rest"
            if result.get("equity_error"):
                self.status_changed.emit(str(result["equity_error"]))
        # Empty or failed partial fetches must never erase a previously useful cache.
        for key, attr in (
            ("upl_usdt_prices", "_upl_usdt_prices"),
            ("position_instruments", "_position_instruments"),
            ("position_tickers", "_position_tickers"),
        ):
            value = result.get(key)
            if value:
                setattr(self, attr, dict(value))
        self._schedule_emit()

    @Slot(int, str, object)
    def _apply_reconcile_result(self, generation: int, reason: str, result: object) -> None:
        if generation != self._generation:
            return
        reconcile_id = int(result.get("reconcile_id", self._active_reconcile_id)) if isinstance(result, dict) else self._active_reconcile_id
        if reconcile_id != self._active_reconcile_id:
            return
        error = result.get("error") if isinstance(result, dict) else result if isinstance(result, Exception) else None
        if isinstance(error, Exception):
            self._reconcile_private_done = True
            self._reconcile_failed_waiting_retry = True
            if self._public_started_event.is_set() and self._public_completed_reconcile_id != reconcile_id:
                self._public_data_in_flight = True
            else:
                self._public_data_in_flight = False
                self._reconcile_in_flight = False
            self.status_changed.emit(f"账户 REST 校验失败，{self._reconcile_retry_delay}秒后自动重试：{error}")
            if self._runtime is not None:
                self._reconcile_retry_timer.start(self._reconcile_retry_delay * 1000)
                self._reconcile_retry_delay = min(self._reconcile_retry_delay * 2, 30)
            return
        if not isinstance(result, dict):
            self._reconcile_private_done = True
            self._public_data_in_flight = False
            self._reconcile_in_flight = False
            return
        self._reconcile_retry_timer.stop()
        self._reconcile_retry_delay = 5
        self._reconcile_failed_waiting_retry = False
        self._reconcile_retry_pending = False
        if int(result.get("started_ws_revision", self._ws_revision)) != self._ws_revision:
            # Account updates do not invalidate public quotes when the set of
            # held instruments is unchanged. Never apply the stale positions.
            current_ids = {getattr(p, "inst_id", None) for p in self._positions}
            result_ids = {getattr(p, "inst_id", None) for p in result.get("positions", [])}
            if current_ids == result_ids and None not in current_ids:
                for key, attr in (
                    ("upl_usdt_prices", "_upl_usdt_prices"),
                    ("position_tickers", "_position_tickers"),
                    ("position_instruments", "_position_instruments"),
                ):
                    value = result.get(key)
                    if value:
                        setattr(self, attr, dict(value))
                self._schedule_emit()
            self.status_changed.emit(f"账户 REST {reason} 校验结果已过期，保留较新的 WS 状态")
            self._reconcile_private_done = True
            self._finish_reconcile_if_ready()
            return
        self._positions = list(result.get("positions") or [])
        self._account = result.get("account")
        self._account_updated_at = result.get("account_updated_at")
        self._orders = self._views_from_pending_orders(list(result.get("pending_orders") or []))
        pending_instruments = result.get("pending_order_instruments")
        if pending_instruments:
            self._position_instruments.update(pending_instruments)
        self._source = "rest"
        self.status_changed.emit(f"账户已通过 REST {reason} 校验")
        if result.get("equity_error"):
            self.status_changed.emit(str(result["equity_error"]))
        self._schedule_emit()
        self._reconcile_private_done = True
        self._finish_reconcile_if_ready()

    @Slot(int, str, int)
    def _queue_cache_refresh(self, generation: int, _channel: str, _version: int) -> None:
        if generation != self._generation or self._runtime is None:
            return
        if _channel == "reconnected":
            self.request_reconcile("ws-reconnected")
            return
        self._pending_cache_refresh = True
        self._schedule_cache_refresh()

    def _schedule_cache_refresh(self) -> None:
        if self._runtime is None or self._cache_in_flight or not self._pending_cache_refresh:
            return
        if self._coalesce_ms == 0:
            self._start_cache_worker()
        elif not self._cache_refresh_timer.isActive():
            self._cache_refresh_timer.start(self._coalesce_ms)

    def _start_cache_worker(self) -> None:
        if self._runtime is None or self._cache_in_flight:
            return
        self._cache_in_flight = True
        self._pending_cache_refresh = False
        generation = self._generation
        runtime = self._runtime
        threading.Thread(
            target=self._run_cache_worker,
            args=(generation, runtime),
            daemon=True,
            name="qt-account-ws-cache",
        ).start()

    def _run_cache_worker(self, generation: int, runtime: object) -> None:
        try:
            credentials = getattr(runtime, "credentials")
            environment = str(getattr(runtime, "environment", "") or "")
            self._cache_completed.emit(
                generation,
                {
                    "positions": self._client.get_cached_private_positions(credentials, environment=environment),
                    "account": self._client.get_cached_private_account_overview(credentials, environment=environment),
                    "orders": self._client.get_cached_private_order_statuses(credentials, environment=environment, limit=80),
                    "algo_orders": self._client.get_cached_algo_order_statuses(credentials, environment=environment, limit=80),
                },
            )
        except Exception as exc:  # noqa: BLE001
            self._cache_completed.emit(generation, exc)

    @Slot(int, object)
    def _apply_cache_result(self, generation: int, result: object) -> None:
        if generation != self._generation:
            return
        self._cache_in_flight = False
        if isinstance(result, Exception):
            self.status_changed.emit(f"账户 WS 缓存读取失败：{result}")
            self._schedule_cache_refresh()
            return
        if not isinstance(result, dict):
            self._schedule_cache_refresh()
            return
        positions_payload = result.get("positions")
        if positions_payload is not None:
            self._positions = list(positions_payload[1])
        account_payload = result.get("account")
        if account_payload is not None:
            next_account = account_payload[1]
            if next_account != self._account:
                self._account_updated_at = datetime.now(timezone.utc)
            self._account = next_account
        updates: list[OrderStatusView] = []
        orders_payload = result.get("orders")
        if orders_payload is not None:
            updates.extend(self._views_from_order_statuses(list(orders_payload[1])))
        algo_payload = result.get("algo_orders")
        if algo_payload is not None:
            updates.extend(self._views_from_algo_orders(list(algo_payload[1])))
        if updates:
            _enqueue_account_fill_notifications(self._profile_name, self._environment, updates)
            self._orders = self._merge_order_updates(self._orders, updates)
        self._ws_revision += 1
        self._source = "ws"
        self.status_changed.emit("账户由 WS 实时更新")
        self._schedule_emit()
        self._schedule_cache_refresh()

    def _views_from_pending_orders(self, orders: list[OkxTradeOrderItem]) -> list[OrderStatusView]:
        feed = OrderFeedThread(None)
        return feed._merge_order_views([], orders)

    def _views_from_order_statuses(self, orders: list[OkxOrderStatus]) -> list[OrderStatusView]:
        feed = OrderFeedThread(None)
        return [feed._to_view(item) for item in orders]

    def _views_from_algo_orders(self, orders: list[OkxTradeOrderItem]) -> list[OrderStatusView]:
        feed = OrderFeedThread(None)
        views: list[OrderStatusView] = []
        for order in orders:
            view = feed._trade_order_to_view(order)
            raw = dict(view.raw)
            raw["_feed_source"] = "ws"
            views.append(replace(view, raw=raw))
        return views

    @staticmethod
    def _merge_order_updates(existing: list[OrderStatusView], updates: list[OrderStatusView]) -> list[OrderStatusView]:
        rows = {OrderFeedThread._view_identity(item): item for item in existing}
        for item in updates:
            key = OrderFeedThread._view_identity(item)
            if key is None:
                continue
            rows[key] = item
        return sorted(rows.values(), key=lambda item: item.update_time or item.created_time or 0, reverse=True)

    def _schedule_emit(self) -> None:
        if self._coalesce_ms == 0:
            self._emit_snapshot()
            return
        if not self._emit_timer.isActive():
            self._emit_timer.start(self._coalesce_ms)

    @Slot()
    def _emit_snapshot(self) -> None:
        if self._runtime is None:
            return
        self.snapshot_ready.emit(
            AccountRealtimeSnapshot(
                profile_name=self._profile_name,
                environment=self._environment,
                positions=tuple(self._positions),
                orders=tuple(self._orders),
                account=self._account,
                generation=self._generation,
                source=self._source,
                position_instruments=dict(self._position_instruments),
                position_tickers=dict(self._position_tickers),
                upl_usdt_prices=dict(self._upl_usdt_prices),
                account_updated_at=self._account_updated_at,
            )
        )


_SHARED_REALTIME_ACCOUNT_STORE: RealtimeAccountStore | None = None


def get_shared_realtime_account_store(*, client: OkxRestClient | object | None = None) -> RealtimeAccountStore:
    global _SHARED_REALTIME_ACCOUNT_STORE
    if _SHARED_REALTIME_ACCOUNT_STORE is None:
        _SHARED_REALTIME_ACCOUNT_STORE = RealtimeAccountStore(client=client)
    return _SHARED_REALTIME_ACCOUNT_STORE
