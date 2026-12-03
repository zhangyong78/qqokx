from decimal import Decimal
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from roll_terminal_qt.account_positions_home import AccountPositionsHomeWidget


class OptionCustomFlattenTest(TestCase):
    def _app(self, side, mark="0.0200", timestamp=1000000):
        runtime = object()
        instrument = SimpleNamespace(inst_type="OPTION")
        client = SimpleNamespace(
            get_mark_price_snapshot=Mock(return_value=(Decimal(mark), timestamp)),
            place_simple_order=Mock(return_value="accepted"),
        )
        app = SimpleNamespace(
            _runtime=runtime,
            _shared_client=client,
            _prepare_selected_position_manual_flatten=Mock(return_value=(
                "credentials", "config", instrument, Decimal("5"), side, None,
                "long" if side == "sell" else "short", "custom_limit",
            )),
            _snap_selected_position_flatten_price=Mock(side_effect=lambda instrument, price, rounding: price),
            _validate_selected_position_limit_not_marketable=Mock(),
        )
        position = SimpleNamespace(inst_id="BTC-USD-261204-53000-P")
        return app, position, instrument, runtime

    def _submit(self, app, position, instrument, runtime, price):
        with patch("roll_terminal_qt.account_positions_home.time.time", return_value=1000):
            return AccountPositionsHomeWidget._submit_selected_position_manual_flatten(
                app, position, "custom_limit", instrument=instrument,
                custom_price=Decimal(price), expected_runtime=runtime,
            )

    def test_buy_and_sell_only_submit_on_correct_side(self):
        for side, good, bad in (("sell", "0.021", "0.019"), ("buy", "0.019", "0.021")):
            with self.subTest(side=side):
                app, position, instrument, runtime = self._app(side)
                for price in (bad, "0.020"):
                    with self.assertRaisesRegex(ValueError, "标记价"):
                        self._submit(app, position, instrument, runtime, price)
                app._shared_client.place_simple_order.assert_not_called()
                _, actual, mode = self._submit(app, position, instrument, runtime, good)
                self.assertEqual((actual, mode), (Decimal(good), "custom_limit"))
                self.assertTrue(app._shared_client.place_simple_order.call_args.kwargs["reduce_only"])

    def test_invalid_tick_stale_quote_and_account_change_do_not_submit(self):
        app, position, instrument, runtime = self._app("sell", timestamp=960000)
        with self.assertRaisesRegex(ValueError, "最新标记价"):
            self._submit(app, position, instrument, runtime, "0.021")
        app._snap_selected_position_flatten_price.return_value = Decimal("0.0205")
        app._snap_selected_position_flatten_price.side_effect = None
        with self.assertRaisesRegex(ValueError, "最小价格"):
            self._submit(app, position, instrument, runtime, "0.021")
        app._runtime = object()
        with self.assertRaisesRegex(ValueError, "账户已切换"):
            self._submit(app, position, instrument, runtime, "0.021")
        app._shared_client.place_simple_order.assert_not_called()

    def test_missing_mark_or_crossing_opposing_quote_rejects_order(self):
        app, position, instrument, runtime = self._app("sell")
        app._shared_client.get_mark_price_snapshot.side_effect = OSError("offline")
        with self.assertRaisesRegex(ValueError, "订单未提交"):
            self._submit(app, position, instrument, runtime, "0.021")
        app._validate_selected_position_limit_not_marketable.side_effect = ValueError("盘口价格交叉")
        with self.assertRaisesRegex(ValueError, "盘口价格交叉"):
            self._submit(app, position, instrument, runtime, "0.021")
        app._shared_client.place_simple_order.assert_not_called()
