from unittest import TestCase

from okx_quant.strategy_catalog import (
    STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID,
    STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID,
    STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID,
    STRATEGY_BTC_EMA55_SLOPE_SHORT_ID,
    STRATEGY_BODY_RETEST_SHORT_ID,
    STRATEGY_CROSS_ID,
    STRATEGY_DYNAMIC_LONG_ID,
    STRATEGY_DYNAMIC_MTF_LONG_ID,
    STRATEGY_DYNAMIC_MTF_SHORT_ID,
    STRATEGY_DYNAMIC_SHORT_ID,
    STRATEGY_EMA5_EMA8_ID,
    STRATEGY_EMA55_SLOPE_SHORT_ID,
    STRATEGY_EMA_BREAKDOWN_SHORT_ID,
    STRATEGY_EMA_BREAKOUT_LONG_ID,
    get_strategy_definition,
)
from okx_quant.strategy_parameters import (
    iter_strategy_parameter_keys,
    normalize_signal_mode_value,
    strategy_fixed_value,
    strategy_is_parameter_editable,
    strategy_uses_parameter,
)


class StrategyParametersTest(TestCase):
    def test_signal_mode_normalizer_accepts_ui_labels_and_stored_values(self) -> None:
        self.assertEqual(normalize_signal_mode_value("双向"), "both")
        self.assertEqual(normalize_signal_mode_value("both"), "both")
        self.assertEqual(normalize_signal_mode_value("long_only"), "long_only")
        self.assertEqual(normalize_signal_mode_value("invalid", "short_only"), "short_only")

    def test_breakout_long_and_breakdown_short_share_same_parameter_keys(self) -> None:
        keys_long = set(iter_strategy_parameter_keys(STRATEGY_EMA_BREAKOUT_LONG_ID))
        keys_short = set(iter_strategy_parameter_keys(STRATEGY_EMA_BREAKDOWN_SHORT_ID))
        self.assertEqual(keys_long, keys_short)
        self.assertIn("entry_reference_ema_period", keys_long)
        self.assertIn("hold_close_exit_bars", keys_long)
        self.assertNotIn("big_ema_period", keys_long)
        self.assertNotIn("signal_mode", keys_long)

    def test_legacy_cross_profile_keeps_signal_mode_key(self) -> None:
        self.assertIn("signal_mode", iter_strategy_parameter_keys(STRATEGY_CROSS_ID))

    def test_dynamic_short_strategy_uses_entry_reference_parameter(self) -> None:
        self.assertTrue(strategy_uses_parameter(STRATEGY_DYNAMIC_SHORT_ID, "entry_reference_ema_period"))

    def test_dynamic_long_strategy_fixed_signal_mode_is_long_only(self) -> None:
        self.assertEqual(strategy_fixed_value(STRATEGY_DYNAMIC_LONG_ID, "signal_mode"), "long_only")
        self.assertFalse(strategy_is_parameter_editable(STRATEGY_DYNAMIC_LONG_ID, "signal_mode", "launcher"))

    def test_dynamic_multi_timeframe_profiles_have_filter_parameters(self) -> None:
        keys_long = set(iter_strategy_parameter_keys(STRATEGY_DYNAMIC_MTF_LONG_ID))
        keys_short = set(iter_strategy_parameter_keys(STRATEGY_DYNAMIC_MTF_SHORT_ID))

        self.assertEqual(keys_long, keys_short)
        self.assertIn("mtf_filter_bar", keys_long)
        self.assertIn("mtf_filter_fast_ema_period", keys_long)
        self.assertIn("mtf_filter_slow_ema_period", keys_long)
        self.assertIn("mtf_reversal_mode", keys_long)
        self.assertEqual(strategy_fixed_value(STRATEGY_DYNAMIC_MTF_LONG_ID, "signal_mode"), "long_only")
        self.assertEqual(strategy_fixed_value(STRATEGY_DYNAMIC_MTF_SHORT_ID, "signal_mode"), "short_only")

    def test_ema5_ema8_strategy_has_fixed_bar_and_ema_periods(self) -> None:
        self.assertEqual(strategy_fixed_value(STRATEGY_EMA5_EMA8_ID, "bar"), "4H")
        self.assertEqual(strategy_fixed_value(STRATEGY_EMA5_EMA8_ID, "ema_period"), 5)
        self.assertEqual(strategy_fixed_value(STRATEGY_EMA5_EMA8_ID, "trend_ema_period"), 8)
        self.assertEqual(strategy_fixed_value(STRATEGY_EMA5_EMA8_ID, "big_ema_period"), 233)
        self.assertFalse(strategy_is_parameter_editable(STRATEGY_EMA5_EMA8_ID, "bar", "backtest"))
        self.assertFalse(strategy_is_parameter_editable(STRATEGY_EMA5_EMA8_ID, "ema_period", "launcher"))

    def test_strategy_parameter_keys_stay_strategy_specific(self) -> None:
        self.assertIn("entry_reference_ema_period", iter_strategy_parameter_keys(STRATEGY_EMA_BREAKOUT_LONG_ID))
        self.assertIn("entry_reference_ema_period", iter_strategy_parameter_keys(STRATEGY_DYNAMIC_LONG_ID))
        self.assertIn("trend_ema_slope_filter_enabled", iter_strategy_parameter_keys(STRATEGY_DYNAMIC_LONG_ID))
        self.assertIn("trend_ema_slope_filter_min_ratio", iter_strategy_parameter_keys(STRATEGY_DYNAMIC_LONG_ID))
        self.assertNotIn("hold_close_exit_bars", iter_strategy_parameter_keys(STRATEGY_DYNAMIC_LONG_ID))
        self.assertIn("hold_close_exit_bars", iter_strategy_parameter_keys(STRATEGY_EMA_BREAKOUT_LONG_ID))

    def test_strategy_definition_exposes_backward_compatible_default_signal_mode(self) -> None:
        self.assertEqual(get_strategy_definition(STRATEGY_DYNAMIC_LONG_ID).default_signal_mode, "long_only")
        self.assertEqual(get_strategy_definition(STRATEGY_DYNAMIC_SHORT_ID).default_signal_mode, "short_only")
        self.assertEqual(get_strategy_definition(STRATEGY_EMA5_EMA8_ID).default_signal_mode, "both")
        self.assertEqual(get_strategy_definition(STRATEGY_BODY_RETEST_SHORT_ID).default_signal_mode, "short_only")
        self.assertEqual(get_strategy_definition(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID).default_signal_mode, "both")

    def test_btc_daily_4h_long_short_definition_uses_real_signal_labels(self) -> None:
        definition = get_strategy_definition(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID)

        self.assertEqual(definition.default_signal_label, "双向")
        self.assertEqual(definition.allowed_signal_labels, ("双向", "只做多", "只做空"))

    def test_ema55_slope_short_strategy_keeps_signal_fixed_but_allows_coin_specific_ma_params(self) -> None:
        keys = set(iter_strategy_parameter_keys(STRATEGY_EMA55_SLOPE_SHORT_ID))

        self.assertIn("bar", keys)
        self.assertIn("atr_period", keys)
        self.assertIn("atr_stop_multiplier", keys)
        self.assertIn("atr_take_multiplier", keys)
        self.assertIn("take_profit_mode", keys)
        self.assertIn("dynamic_two_r_break_even", keys)
        self.assertIn("dynamic_break_even_trigger_r", keys)
        self.assertIn("dynamic_fee_offset_enabled", keys)
        self.assertIn("trend_ema_slope_filter_min_ratio", keys)
        self.assertIn("time_stop_break_even_enabled", keys)
        self.assertIn("time_stop_break_even_bars", keys)
        self.assertIn("dynamic_trailing_step_r", keys)
        self.assertEqual(strategy_fixed_value(STRATEGY_EMA55_SLOPE_SHORT_ID, "signal_mode"), "short_only")
        self.assertIsNone(strategy_fixed_value(STRATEGY_EMA55_SLOPE_SHORT_ID, "ema_period"))
        self.assertIsNone(strategy_fixed_value(STRATEGY_EMA55_SLOPE_SHORT_ID, "trend_ema_period"))
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_EMA55_SLOPE_SHORT_ID, "ema_period", "backtest"))

    def test_btc_ema55_slope_short_strategy_keeps_only_core_parameters(self) -> None:
        keys = set(iter_strategy_parameter_keys(STRATEGY_BTC_EMA55_SLOPE_SHORT_ID))

        self.assertIn("atr_period", keys)
        self.assertIn("atr_stop_multiplier", keys)
        self.assertIn("ema55_slope_exit_enabled", keys)
        self.assertIn("ema55_slope_lock_profit_enabled", keys)
        self.assertIn("ema55_slope_lock_profit_trigger_r", keys)
        self.assertIn("ema55_slope_negative_entry_bars", keys)
        self.assertIn("trend_ema_slope_filter_min_ratio", keys)
        self.assertNotIn("atr_take_multiplier", keys)
        self.assertNotIn("take_profit_mode", keys)
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_EMA55_SLOPE_SHORT_ID, "ema_type"), "ema")
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_EMA55_SLOPE_SHORT_ID, "ema_period"), 55)
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_EMA55_SLOPE_SHORT_ID, "signal_mode"), "short_only")
        self.assertFalse(strategy_is_parameter_editable(STRATEGY_BTC_EMA55_SLOPE_SHORT_ID, "ema_type", "launcher"))
        self.assertFalse(strategy_is_parameter_editable(STRATEGY_BTC_EMA55_SLOPE_SHORT_ID, "ema_period", "launcher"))

    def test_btc_ema15_ma50_pullback_profiles_share_same_research_parameter_set(self) -> None:
        keys_long = set(iter_strategy_parameter_keys(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID))
        keys_short = set(iter_strategy_parameter_keys(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID))

        self.assertEqual(keys_long, keys_short)
        self.assertIn("cross_window_bars", keys_long)
        self.assertIn("max_pullback_index", keys_long)
        self.assertIn("exit_mode", keys_long)
        self.assertIn("dynamic_protection_rules", keys_long)
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "signal_mode"), "long_only")
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "signal_mode"), "short_only")
        self.assertIsNone(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "ema_type"))
        self.assertIsNone(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "ema_period"))
        self.assertIsNone(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "trend_ema_type"))
        self.assertIsNone(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "trend_ema_period"))
        self.assertIsNone(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "ema_type"))
        self.assertIsNone(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "ema_period"))
        self.assertIsNone(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "trend_ema_type"))
        self.assertIsNone(strategy_fixed_value(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "trend_ema_period"))
        self.assertFalse(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "bar", "backtest"))
        self.assertFalse(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "bar", "backtest"))
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "ema_type", "backtest"))
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "ema_period", "backtest"))
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "trend_ema_type", "backtest"))
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_LONG_ID, "trend_ema_period", "backtest"))
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "ema_type", "backtest"))
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "ema_period", "backtest"))
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "trend_ema_type", "backtest"))
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_BTC_EMA15_MA50_PULLBACK_SHORT_ID, "trend_ema_period", "backtest"))

    def test_btc_daily_4h_long_short_profile_fixes_daily_filter_and_trend_defaults(self) -> None:
        keys = set(iter_strategy_parameter_keys(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID))

        self.assertIn("signal_mode", keys)
        self.assertIn("cross_window_bars", keys)
        self.assertIn("max_pullback_index", keys)
        self.assertIn("exit_mode", keys)
        self.assertIn("dynamic_protection_rules", keys)
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "bar"), "4H")
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "ema_type"), "ema")
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "ema_period"), 15)
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "trend_ema_type"), "ma")
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "trend_ema_period"), 50)
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "daily_filter_enabled"), True)
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "daily_filter_mode"), "close_vs_ma")
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "daily_filter_ma_type"), "ma")
        self.assertEqual(strategy_fixed_value(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "daily_filter_period"), 50)
        self.assertTrue(strategy_is_parameter_editable(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "signal_mode", "backtest"))
        self.assertFalse(strategy_is_parameter_editable(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "bar", "backtest"))
        self.assertFalse(strategy_is_parameter_editable(STRATEGY_BTC_DAILY_4H_LONG_SHORT_ID, "daily_filter_period", "backtest"))
