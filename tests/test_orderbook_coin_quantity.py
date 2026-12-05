from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from PySide6.QtWidgets import QApplication, QMessageBox
from PySide6.QtCore import Qt

from okx_quant.models import Instrument
from roll_terminal_qt.orderbook_trading_page import OrderBookTradingPage, _coin_to_order_size


def option():
    return Instrument(inst_id="BTC-USD-261204-53000-P", inst_type="OPTION", tick_size=Decimal("0.0001"),
                      lot_size=Decimal("1"), min_size=Decimal("1"), state="live", ct_val=Decimal("1"),
                      ct_mult=Decimal("0.01"), ct_val_ccy="BTC")


def test_option_quantity_exactly_respects_contract_units():
    assert _coin_to_order_size(option(), Decimal("0.1")) == (Decimal("10"), "BTC")
    with pytest.raises(ValueError, match="步长"):
        _coin_to_order_size(option(), Decimal("0.015"))
    missing = option().__class__(inst_id="BTC-USD-261204-53000-P", inst_type="OPTION", tick_size=Decimal("0.0001"),
                                 lot_size=Decimal("1"), min_size=Decimal("1"), state="live")
    with pytest.raises(ValueError, match="合约面值"):
        _coin_to_order_size(missing, Decimal("0.1"))


def test_double_click_and_confirm_passes_contracts_without_submitting(monkeypatch):
    app = QApplication.instance() or QApplication([])
    page = OrderBookTradingPage(profile_name="test")
    instrument = option()
    runtime = SimpleNamespace(environment="demo", position_mode="net", credentials=object())
    page._instrument = instrument
    page._runtime = runtime
    page.inst.setText(instrument.inst_id)
    page._positions = [SimpleNamespace(inst_id=instrument.inst_id, pos_side="net", position=Decimal("-10"),
                                       avg_price=Decimal("0.0044"), unrealized_pnl=Decimal("-0.01"),
                                       mark_price=Decimal("0.02"), last_price=Decimal("0.02"))]
    page._render_account_status()
    assert "-0.1 BTC" in page.positions_table.item(0, 1).text()
    assert "10 张" in page.positions_table.item(0, 1).text()
    page._position_quantity_double_clicked(0, 1)
    assert page.size.text() == "0.1"
    page.price.setText("0.02")
    assert "10 张" in page.size_note.text()
    calls = []
    class Worker:
        def __init__(self, runtime, instrument, side, size, price):
            calls.append((size, price))
            self.done = SimpleNamespace(connect=lambda callback: None)
        def start(self):
            pass
        def isRunning(self):
            return False
    with patch("roll_terminal_qt.orderbook_trading_page._SubmitWorker", Worker), \
         patch("roll_terminal_qt.orderbook_trading_page.load_runtime", return_value=runtime), \
         patch.object(QMessageBox, "question", return_value=QMessageBox.StandardButton.Yes) as confirm:
        page._confirm_submit()
    assert calls == [(Decimal("10"), Decimal("0.02"))]
    assert "0.1 BTC" in confirm.call_args.args[2]
    assert "10 张" in confirm.call_args.args[2]
    page.close()
    app.processEvents()


def test_orderbook_refresh_timer_tracks_active_page():
    app = QApplication.instance() or QApplication([])
    page = OrderBookTradingPage(profile_name="test")
    assert page._timer.interval() == 2000
    with patch.object(app, "applicationState", return_value=Qt.ApplicationState.ApplicationActive):
        page.set_page_active(True)
        assert page._timer.isActive()
        page.set_page_active(False)
    assert not page._timer.isActive()
    page.close()
    app.processEvents()
