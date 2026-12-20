from pathlib import Path
from unittest import TestCase

from okx_quant.strategy_profiles import read_strategy_bundle
from okx_quant.ui_shell import _strategy_template_bundle_from_payload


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
            "DOGE": ("4H", 14),
            "BNB": ("1D", 10),
            "XAU": ("4H", 20),
            "NVDA": ("1D", 14),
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
                self.assertEqual(config.atr_stop_multiplier, 0)
                self.assertEqual(config.atr_take_multiplier, 0)

