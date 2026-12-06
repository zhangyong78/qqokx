from __future__ import annotations

import ctypes
import os
import threading
from collections.abc import Callable
from urllib import request

from PySide6.QtCore import QObject, QThread, Signal, Slot

from okx_quant.network_transport import refresh_http_proxy_settings
from okx_quant.okx_client import OkxRestClient


def _register_route_change(callback: Callable[[], None]) -> tuple[object | None, object | None]:
    """Subscribe to IPv4 and IPv6 route updates on Windows, when available."""
    if os.name != "nt":
        return None, None
    try:
        iphlpapi = ctypes.WinDLL("iphlpapi.dll")
        callback_type = ctypes.WINFUNCTYPE(None, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int)
        native_callback = callback_type(lambda *_args: callback())
        notify = iphlpapi.NotifyRouteChange2
        notify.argtypes = [
            ctypes.c_ushort,
            callback_type,
            ctypes.c_void_p,
            ctypes.c_ubyte,
            ctypes.POINTER(ctypes.c_void_p),
        ]
        notify.restype = ctypes.c_ulong
        handle = ctypes.c_void_p()
        result = notify(0, native_callback, None, 0, ctypes.byref(handle))
        if result != 0:
            return None, None
        return iphlpapi, (handle, native_callback)
    except (AttributeError, OSError):
        return None, None


def _cancel_route_change(registration: tuple[object | None, object | None]) -> None:
    iphlpapi, state = registration
    if iphlpapi is None or state is None:
        return
    handle, _callback = state
    try:
        cancel = iphlpapi.CancelMibChangeNotify2
        cancel.argtypes = [ctypes.c_void_p]
        cancel.restype = ctypes.c_ulong
        cancel(handle)
    except (AttributeError, OSError):
        return


class NetworkRecoveryMonitor(QThread):
    """Watch Windows route/proxy changes without doing Windows I/O on Qt's UI thread."""

    recovered = Signal(str)

    def __init__(self, parent: QObject | None = None) -> None:
        super().__init__(parent)
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._manual = threading.Event()

    def request_recovery(self) -> None:
        self._manual.set()
        self._wake.set()

    def stop_monitoring(self) -> None:
        self._stop.set()
        self._wake.set()

    def run(self) -> None:
        route_changed = threading.Event()

        def mark_route_changed() -> None:
            route_changed.set()
            self._wake.set()

        registration = _register_route_change(mark_route_changed)
        proxy_snapshot = self._read_system_proxies()
        while not self._stop.is_set():
            self._wake.wait(5.0)
            self._wake.clear()
            if self._stop.is_set():
                break
            if route_changed.is_set():
                while not self._stop.is_set():
                    self._wake.clear()
                    if not self._wake.wait(0.75):
                        break
            manual = self._manual.is_set()
            self._manual.clear()
            had_route_change = route_changed.is_set()
            route_changed.clear()
            current_proxies = self._read_system_proxies()
            changed = had_route_change or current_proxies != proxy_snapshot
            proxy_snapshot = current_proxies
            if not manual and not changed:
                continue
            try:
                refresh_http_proxy_settings()
                OkxRestClient.reconnect_public_market_data_connections()
            except Exception as exc:  # noqa: BLE001
                self.recovered.emit(f"网络恢复检查失败：{exc}")
                continue
            reason = "手动重连" if manual else "网络路由或系统代理变化"
            self.recovered.emit(reason)
        _cancel_route_change(registration)

    @staticmethod
    def _read_system_proxies() -> tuple[tuple[str, str], ...]:
        try:
            return tuple(sorted((str(key), str(value)) for key, value in request.getproxies().items()))
        except Exception:  # noqa: BLE001
            return ()



class NetworkRecoveryDispatcher(QObject):
    def __init__(self, window: object, parent: QObject | None = None) -> None:
        super().__init__(parent)
        self._window = window

    @Slot(str)
    def dispatch(self, reason: str) -> None:
        window = self._window
        handler = getattr(window, "_on_network_recovered", None)
        if callable(handler):
            handler(reason)
            return
        if not reason.startswith("网络恢复检查失败"):
            targets = [window]
            find_children = getattr(window, "findChildren", None)
            if callable(find_children):
                targets.extend(find_children(QObject))
            for target in targets:
                recover = getattr(target, "on_network_recovered", None)
                if callable(recover):
                    recover()
        status_bar = getattr(window, "statusBar", None)
        if callable(status_bar):
            status_bar().showMessage(reason, 5000)
