from pathlib import Path
from unittest import TestCase

from okx_quant.strategy_profiles import read_strategy_bundle
from okx_quant.strategy_catalog import STRATEGY_XZZB_WEEKLY_B_ID, get_strategy_definition
from okx_quant.strategy_parameters import iter_strategy_parameter_keys
from okx_quant.strategy_ui_schema import get_strategy_ui_schema
from okx_quant.ui_shell import (
    QuantApp,
    _strategy_template_bundle_from_payload,
    _strategy_template_record_from_payload,
)


class XzzbParameterBundleTest(TestCase):
    def test_xiaoyu_xzzb_bundle_imports_latest_best_presets_for_backtest_and_live(self) -> None:
        path = Path(__file__).resolve().parents[1] / "okx_quant" / "data" / "xiaoyu_xzzb.json"
        bundle = read_strategy_bundle(path)
        self.assertEqual(bundle.bundle_name, "小雨XZZB")
        self.assertFalse(bundle.auto_start_on_import)
        self.assertFalse(bundle.backtest_only)
        self.assertEqual(len(bundle.profiles), 7)

        imported = _strategy_template_bundle_from_payload(bundle.to_payload())
        self.assertIsNotNone(imported)
        assert imported is not None
        self.assertEqual(len(imported.items), 7)
        self.assertIsNotNone(_strategy_template_record_from_payload(bundle.profiles[0].to_payload()))

        expected = {
            "BTC": ("1H", 20),
            "ETH": ("1H", 14),
            "SOL": ("4H", 14),
            "DOGE": ("1H", 20),
            "BNB": ("1H", 10),
            "XAU": ("4H", 20),
            "NVDA": ("4H", 20),
        }
        from okx_quant.backtest_ui import _deserialize_strategy_config

        for profile in bundle.profiles:
            config = _deserialize_strategy_config(dict(profile.config_snapshot))
            self.assertIsNotNone(config)
            assert config is not None
            symbol = config.inst_id.split("-", 1)[0]
            with self.subTest(symbol=symbol):
                self.assertEqual(profile.strategy_id, "xzzb_weekly_b")
                self.assertEqual((config.bar, config.atr_period), expected[symbol])
                self.assertEqual(config.mtf_filter_bar, "1D")
                self.assertEqual(config.daily_filter_summary(), "XZZB 已收盘1D同色过滤")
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

    def test_legacy_xiaoyu_xzzb_live_bundle_is_preserved(self) -> None:
        path = Path(__file__).resolve().parents[1] / "okx_quant" / "data" / "xiaoyu_xzzb_live_legacy.json"
        bundle = read_strategy_bundle(path)
        self.assertEqual(bundle.bundle_name, "小雨XZZB")
        self.assertFalse(bundle.backtest_only)
        self.assertEqual(len(bundle.profiles), 7)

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

