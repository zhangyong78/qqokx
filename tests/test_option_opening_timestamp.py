from dataclasses import replace
from decimal import Decimal

from okx_quant.okx_client import OkxFillHistoryItem
from okx_quant.ui_shell import _position_original_option_values
from tests.test_position_upl_conversion import _make_position


def test_opening_fill_one_millisecond_before_position_creation():
    inst_id = "BTC-USD-261206-40000-P"
    position = replace(_make_position(inst_id=inst_id, upl="0", margin_ccy="BTC"),
                       pos_side="net", position=Decimal("200"),
                       raw={"cTime": "1001", "uTime": "1001"})
    fill = OkxFillHistoryItem(fill_time=1000, inst_id=inst_id, inst_type="OPTION", side="buy",
                              pos_side="net", fill_price=Decimal("0.0026"), fill_size=Decimal("200"),
                              fill_fee=None, fee_currency="BTC", pnl=None, order_id="1", trade_id="1",
                              exec_type=None, raw={"fillPxUsd": "135.56296"})
    assert _position_original_option_values(position, {}, (fill,)) == (Decimal("0.0052"), Decimal("271.12592"))
    assert _position_original_option_values(position, {}, (replace(fill, fill_time=999),)) == (None, None)
    assert _position_original_option_values(position, {}, (replace(fill, fill_size=Decimal("199")),)) == (None, None)
