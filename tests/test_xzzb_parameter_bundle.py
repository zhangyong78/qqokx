from pathlib import Path
from unittest import TestCase

from okx_quant.strategy_profiles import read_strategy_bundle
from okx_quant.strategy_catalog import STRATEGY_XZZB_WEEKLY_B_ID, get_strategy_definition
from okx_quant.strategy_parameters import iter_strategy_parameter_keys
from okx_quant.strategy_ui_schema import get_strategy_ui_schema
from okx_quant.ui_shell import QuantApp, _strategy_template_bundle_from_payload


class XzzbParameterBundleTest(TestCase):
    def test_xiaoyu_xzzb_bundle_imports_all_best_presets_without_auto_start(self) -> None:
        path = Path(__file__).resolve().parents[1] / "okx_quant" / "data" / "xiaoyu_xzzb.json"
        bundle = read_strategy_bundle(path)
        self.assertEqual(bundle.bundle_name, "小雨XZZB")
        self.assertFalse(bundle.auto_start_on_import)
        self.assertEqual(len(bundle.profiles), 7)

        imported = _strategy_template_bundle_from_payload(bundle.to_payload())
        self.assertIsNotNone(imported)
        assert imported is not None
        self.assertEqual(imported.package_name, "小雨XZZB")
        self.assertFalse(imported.auto_start_on_import)
        self.assertEqual(len(imported.items), 7)

        expected = {
            "BTC": ("1D", 10),
            "ETH": ("1D", 10),
            "SOL": ("1D", 10),
            "DOGE": ("4H", 20),
            "BNB": ("1D", 10),
            "XAU": ("4H", 15),
            "NVDA": ("1D", 15),
        }
        for item in imported.items:
            config = item.record.config
            symbol = config.inst_id.split("-", 1)[0]
            with self.subTest(symbol=symbol):
                self.assertEqual(item.record.strategy_id, "xzzb_weekly_b")
                self.assertEqual((config.bar, config.atr_period), expected[symbol])
                self.assertEqual(config.signal_mode, "both")
                self.assertEqual(config.position_mode, "net")
                self.assertEqual(config.environment, "demo")
                self.assertEqual(config.run_mode, "trade")
                self.assertEqual(config.tp_sl_mode, "local_trade")
                self.assertEqual(config.entry_side_mode, "follow_signal")
                self.assertEqual(config.risk_amount, 100)
                self.assertEqual(config.atr_stop_multiplier, 3)
                self.assertEqual(config.atr_take_multiplier, 0)
                self.assertEqual(config.take_profit_mode, "fixed")

    def test_xzzb_ui_profile_has_no_atr_stop_or_dynamic_exit_parameters(self) -> None:
        self.assertEqual(
            iter_strategy_parameter_keys(STRATEGY_XZZB_WEEKLY_B_ID),
            ("bar", "signal_mode", "atr_period"),
        )
        schema = get_strategy_ui_schema(STRATEGY_XZZB_WEEKLY_B_ID)
        self.assertFalse(schema.supports_dynamic_take_profit)
        self.assertTrue(all(values["take_profit_mode"] == "fixed" for values in schema.parameter_defaults.values()))
        self.assertTrue(all(values["take_profit_mode"] == "fixed" for values in schema.extra_defaults.values()))

    def test_semi_auto_config_keeps_fixed_xzzb_atr_stop(self) -> None:
        app = object.__new__(QuantApp)
        config = QuantApp._build_strategy_config_from_isolated_values(
            app,
            get_strategy_definition(STRATEGY_XZZB_WEEKLY_B_ID),
            {"symbol": "BTC-USDT-SWAP"},
        )
        self.assertEqual(config.atr_stop_multiplier, 3)
        self.assertEqual(config.atr_take_multiplier, 0)
        self.assertEqual(config.take_profit_mode, "fixed")

