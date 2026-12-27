from __future__ import annotations

import unittest
import time
from unittest.mock import patch

from PySide6.QtCore import QCoreApplication, QEvent
from PySide6.QtWidgets import QApplication, QWidget


class QtWidgetTestCase(unittest.TestCase):
    _app: QApplication

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls._app = QApplication.instance() or QApplication([])
        cls._offline_quote_patches = [
            patch("okx_quant.okx_client.OkxRestClient.get_tickers", return_value=[]),
            patch("okx_quant.deribit_client.DeribitRestClient.get_volatility_index_candles", return_value=[]),
        ]
        for patcher in cls._offline_quote_patches:
            patcher.start()

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls._app.processEvents()
        finally:
            for patcher in reversed(getattr(cls, "_offline_quote_patches", [])):
                patcher.stop()
            super().tearDownClass()

    @classmethod
    def dispose_widget(cls, widget: QWidget) -> None:
        widget.close()
        if widget.__class__.__name__ == "KlineAnalysisWindow":
            deadline = time.monotonic() + 10
            while not bool(getattr(widget, "_shutdown_complete", False)) and time.monotonic() < deadline:
                # Tests often stub QTimer.singleShot to suppress automatic
                # data reloads. Poll shutdown directly so that stubbed timers
                # cannot leave completed worker threads attached to the window.
                widget._poll_shutdown_loaders()
                cls._app.processEvents()
                QCoreApplication.sendPostedEvents(None, QEvent.Type.DeferredDelete)
                time.sleep(0.01)
            if not bool(getattr(widget, "_shutdown_complete", False)):
                raise AssertionError("KlineAnalysisWindow did not finish worker shutdown in the Qt test")
            return
        shutdown = getattr(widget, "shutdown", None)
        if callable(shutdown):
            try:
                shutdown_result = shutdown(wait_ms=1500)
            except TypeError:
                shutdown_result = shutdown()
            if shutdown_result is False:
                raise AssertionError(f"{widget.__class__.__name__} did not finish worker shutdown in the Qt test")
            cls._app.processEvents()
            QCoreApplication.sendPostedEvents(None, QEvent.Type.DeferredDelete)
        widget.deleteLater()
        cls._app.processEvents()
