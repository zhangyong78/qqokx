from pathlib import Path
from unittest import TestCase

from okx_quant.strategy_profiles import read_strategy_bundle
from okx_quant.ui_shell import _strategy_template_bundle_from_payload


class SarParameterBundleTest(TestCase):
    def test_xiaoyu_sar_bundle_is_importable_and_contains_each_best_preset(self) -> None:
        path = Path(__file__).resolve().parents[1] / "okx_quant" / "data" / "xiaoyu_sar.json"
        bundle = read_strategy_bundle(path)
        self.assertEqual(bundle.bundle_name, "小雨SAR")
        self.assertFalse(bundle.auto_start_on_import)
        self.assertEqual(len(bundle.profiles), 8)

        imported = _strategy_template_bundle_from_payload(bundle.to_payload())
        self.assertIsNotNone(imported)
        assert imported is not None
        self.assertEqual(imported.package_name, "小雨SAR")
        self.assertEqual(len(imported.items), 8)
        expected = {
            "XAU": ("4H", "E", 10),
            "SOXL": ("1H", "E", 20),
            "NVDA": ("1H", "F", 20),
            "BTC": ("4H", "E", 20),
            "ETH": ("1H", "E", 20),
            "SOL": ("4H", "F", 10),
            "DOGE": ("4H", "F", 20),
            "BNB": ("1H", "F", 20),
        }
        for item in imported.items:
            config = item.record.config
            symbol = config.inst_id.split("-", 1)[0]
            with self.subTest(symbol=symbol):
                self.assertEqual(item.record.strategy_id, "sar_ef")
                self.assertEqual((config.bar, config.sar_version, config.atr_period), expected[symbol])
                self.assertEqual(str(config.risk_amount), "100")
                self.assertEqual(config.tp_sl_mode, "local_trade")

